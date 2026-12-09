using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Hosted background service managing endpoint registration, bidirectional gRPC <c>ConsumeStream</c> loops,
/// automatic jittered exponential reconnect on broker outage (<c>FR-024</c>, <c>FR-045</c>, <c>NFR-003</c>),
/// in-flight message tracking, and graceful shutdown draining (<c>FR-018</c>, <c>NFR-019</c>).
/// </summary>
internal sealed partial class ServiceBrokerClientHostedService : IHostedService, IDisposable
{
    private const int AdaptiveHeartbeatLeaseMultiplier = 2;
    private const double MinAdaptiveHeartbeatIntervalMs = 100.0;
    private const double AdaptiveHeartbeatLeaseDivisor = 3.0;
    private static readonly TimeSpan ImmediateRetryWarningThreshold = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan StreamCloseGraceTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan FinalCleanupWaitTimeout = TimeSpan.FromSeconds(2);

    private readonly ClientConfigurationSnapshot _config;
    private readonly IBrokerGrpcTransport _transport;
    private readonly MessageDispatcher _dispatcher;
    private readonly ILogger<ServiceBrokerClientHostedService> _logger;
    private readonly TimeProvider _timeProvider;

    private readonly ConcurrentDictionary<string, EndpointStreamSession> _sessions = new(StringComparer.OrdinalIgnoreCase);
    private CancellationTokenSource? _stopAcceptingCts;
    private CancellationTokenSource? _abortExecutionCts;

    public ServiceBrokerClientHostedService(
        ClientConfigurationSnapshot config,
        IBrokerGrpcTransport transport,
        MessageDispatcher dispatcher,
        ILogger<ServiceBrokerClientHostedService> logger,
        TimeProvider? timeProvider = null)
    {
        _config = config;
        _transport = transport;
        _dispatcher = dispatcher;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public EndpointStreamState GetEndpointState(string endpointName) =>
        _sessions.TryGetValue(endpointName, out EndpointStreamSession? session)
            ? session.State
            : EndpointStreamState.Stopped;

    public IReadOnlyDictionary<string, EndpointStreamState> GetEndpointStates()
    {
        var result = new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase);
        foreach (EndpointStreamSession session in _sessions.Values)
        {
            result[session.Endpoint.EndpointName] = session.State;
        }

        return result;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (_config.Options.LogMessagePayloads)
        {
            LogPayloadLoggingEnabledWarning(_logger, _config.Options.ApplicationName);
        }

        if (_config.Endpoints.Count == 0)
        {
            LogClientStarted(_logger, _config.Options.ApplicationName, 0);
            return;
        }

        _stopAcceptingCts = new CancellationTokenSource();
        _abortExecutionCts = new CancellationTokenSource();

        try
        {
            foreach (ClientEndpointRegistration endpoint in _config.Endpoints)
            {
                TimeSpan maxImmediateDelay = endpoint.ImmediateRetryPolicy.ComputeMaxTotalDelay();
                if (maxImmediateDelay > ImmediateRetryWarningThreshold)
                {
                    LogLongImmediateRetryDelayWarning(_logger, endpoint.EndpointName, (int)maxImmediateDelay.TotalSeconds);
                }

                IBrokerConsumeStream? initialStream = null;
                try
                {
                    await _transport.RegisterEndpointAsync(endpoint, cancellationToken).ConfigureAwait(false);
                    initialStream = await _transport
                        .OpenConsumeStreamAsync(endpoint, _abortExecutionCts.Token, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException and not ServiceBrokerConfigurationException)
                {
                    LogStreamError(_logger, endpoint.EndpointName, ex);
                }

                EndpointStreamState initialState = initialStream is not null
                    ? EndpointStreamState.Connected
                    : EndpointStreamState.Reconnecting;
                var session = new EndpointStreamSession(endpoint, initialStream, initialState);
                if (initialState == EndpointStreamState.Connected)
                {
                    ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.EndpointName, ServiceBrokerDiagnostics.Components.Client, +1);
                }

                _sessions[endpoint.EndpointName] = session;
                session.PumpTask = RunEndpointSupervisorAsync(session, _stopAcceptingCts.Token, _abortExecutionCts.Token);
            }
        }
        catch
        {
            await CleanupStartupFailureAsync().ConfigureAwait(false);
            throw;
        }

        LogClientStarted(_logger, _config.Options.ApplicationName, _config.Endpoints.Count);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        EndpointStreamSession[] sessions = [.. _sessions.Values];
        if (sessions.Length == 0)
        {
            Dispose();
            return;
        }

        // 1. Stop accepting new deliveries & cancel any reconnect wait loops immediately (<= 2s idle SLA, NFR-019)
        if (_stopAcceptingCts is not null)
        {
            await _stopAcceptingCts.CancelAsync().ConfigureAwait(false);
        }

        await Task.WhenAll(sessions.Select(static s => SafeSendDrainAsync(s.CurrentStream))).ConfigureAwait(false);

        // 2. Allow in-flight consumer executions (including late deliveries before Drain takes effect)
        //    to finish and transmit their ACK up to ShutdownTimeout (FR-018)
        using var drainTimerCts = new CancellationTokenSource(_config.Options.ShutdownTimeout, _timeProvider);
        using var drainTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, drainTimerCts.Token);
        await DrainInFlightTasksAsync(sessions, drainTimeoutCts.Token).ConfigureAwait(false);

        // 3. Half-close client request streams cleanly so Service processes all queued ACKs & commits SQL txs before closing
        await Task.WhenAll(sessions.Select(static s => SafeCompleteRequestsAsync(s.CurrentStream))).ConfigureAwait(false);

        Task[] pumpTasks = sessions
            .Where(static s => s.PumpTask is not null)
            .Select(static s => s.PumpTask!)
            .ToArray();

        if (pumpTasks.Length > 0)
        {
            using var closeTimerCts = new CancellationTokenSource(StreamCloseGraceTimeout, _timeProvider);
            using var closeGraceCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, closeTimerCts.Token);
            try
            {
                await Task.WhenAll(pumpTasks).WaitAsync(closeGraceCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                if (_abortExecutionCts is not null)
                {
                    await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
                }
            }
        }

        await FinalizeSessionsAsync(sessions, cancellationToken).ConfigureAwait(false);
    }

    private async Task DrainInFlightTasksAsync(EndpointStreamSession[] sessions, CancellationToken drainToken)
    {
        try
        {
            while (true)
            {
                Task[] inFlight = sessions.SelectMany(static s => s.InFlightTasks.Values).ToArray();
                if (inFlight.Length == 0)
                {
                    break;
                }

                await Task.WhenAll(inFlight).WaitAsync(drainToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            if (_abortExecutionCts is not null)
            {
                await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task CleanupStartupFailureAsync()
    {
        if (_stopAcceptingCts is not null)
        {
            await _stopAcceptingCts.CancelAsync().ConfigureAwait(false);
        }

        EndpointStreamSession[] sessions = [.. _sessions.Values];
        await FinalizeSessionsAsync(sessions, CancellationToken.None).ConfigureAwait(false);
    }

    private async Task FinalizeSessionsAsync(EndpointStreamSession[] sessions, CancellationToken cancellationToken)
    {
        if (_abortExecutionCts is not null)
        {
            await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
        }

        foreach (EndpointStreamSession session in sessions)
        {
            if (session.PumpTask is not null)
            {
                try
                {
                    using var pumpWaitCts = new CancellationTokenSource(FinalCleanupWaitTimeout, _timeProvider);
                    using var pumpLinkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, pumpWaitCts.Token);
                    await session.PumpTask.WaitAsync(pumpLinkedCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected on shutdown or bounded wait expiration.
                }
            }
        }

        Task[] remaining = sessions.SelectMany(static s => s.InFlightTasks.Values).ToArray();
        if (remaining.Length > 0)
        {
            using var finalWaitCts = new CancellationTokenSource(FinalCleanupWaitTimeout, _timeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, finalWaitCts.Token);
            try
            {
                await Task.WhenAll(remaining).WaitAsync(linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when aborted or bounded wait expires for non-cooperative consumer.
            }
        }

        foreach (EndpointStreamSession session in sessions)
        {
            TransitionAndUpdateMetrics(session, EndpointStreamState.Stopped);

            IBrokerConsumeStream? stream = session.SwapStream(null);
            if (stream is not null)
            {
                await stream.DisposeAsync().ConfigureAwait(false);
            }
        }

        _sessions.Clear();
        Dispose();
    }

    public void Dispose()
    {
        _stopAcceptingCts?.Dispose();
        _stopAcceptingCts = null;
        _abortExecutionCts?.Dispose();
        _abortExecutionCts = null;
    }

    private async Task RunEndpointSupervisorAsync(
        EndpointStreamSession session,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        int reconnectAttempt = 0;

        while (!stopAcceptingToken.IsCancellationRequested)
        {
            IBrokerConsumeStream? stream = session.CurrentStream;
            if (stream is null)
            {
                TransitionAndUpdateMetrics(session, EndpointStreamState.Reconnecting);
                TimeSpan delay = ClientReconnectBackoff.ComputeDelay(
                    reconnectAttempt,
                    _config.Options.ReconnectMinDelay,
                    _config.Options.ReconnectMaxDelay);
                reconnectAttempt++;

                LogReconnectAttempt(_logger, session.Endpoint.EndpointName, reconnectAttempt, (int)delay.TotalMilliseconds);
                try
                {
                    await Task.Delay(delay, _timeProvider, stopAcceptingToken).ConfigureAwait(false);

                    // Replay RegisterEndpoint idempotently and reopen ConsumeStream with fresh credits (SPEC-08 §7.2)
                    await _transport.RegisterEndpointAsync(session.Endpoint, stopAcceptingToken).ConfigureAwait(false);
                    Task<IBrokerConsumeStream> openTask = _transport.OpenConsumeStreamAsync(
                        session.Endpoint,
                        abortExecutionToken,
                        stopAcceptingToken);
                    IBrokerConsumeStream reconnected;
                    try
                    {
                        reconnected = await openTask.WaitAsync(stopAcceptingToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
                    {
                        _ = ObserveAndDisposeLateOpenStreamAsync(openTask);
                        break;
                    }

                    if (stopAcceptingToken.IsCancellationRequested ||
                        !session.TryTransitionState(EndpointStreamState.Reconnecting, EndpointStreamState.Connected))
                    {
                        await reconnected.DisposeAsync().ConfigureAwait(false);
                        break;
                    }

                    ServiceBrokerMetrics.AdjustActiveGrpcStreams(session.Endpoint.EndpointName, ServiceBrokerDiagnostics.Components.Client, +1);
                    session.SwapStream(reconnected);
                    if (stopAcceptingToken.IsCancellationRequested)
                    {
                        await SafeSendDrainAsync(reconnected).ConfigureAwait(false);
                        await SafeCompleteRequestsAsync(reconnected).ConfigureAwait(false);
                        break;
                    }

                    reconnectAttempt = 0;
                    LogConnectivityRecovered(_logger, session.Endpoint.EndpointName);
                    stream = reconnected;
                }
                catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    LogStreamError(_logger, session.Endpoint.EndpointName, ex);
                    continue;
                }
            }

            bool streamFailed = false;
            var streamState = new StreamRuntimeState();
            using var streamAbortCts = CancellationTokenSource.CreateLinkedTokenSource(abortExecutionToken);

            try
            {
                await foreach (ConsumeServerEvent serverEvent in stream
                    .ReadEventsAsync(abortExecutionToken)
                    .ConfigureAwait(false))
                {
                    switch (serverEvent.Kind)
                    {
                        case ConsumeServerEventKind.ServerDraining:
                            streamState.MarkDraining();
                            LogServerDrainingReceived(_logger, session.Endpoint.EndpointName, serverEvent.DrainingReason ?? string.Empty);
                            break;

                        case ConsumeServerEventKind.LeaseExtended when serverEvent.DeliveryId is not null && serverEvent.NewLeaseExpiresAt is { } extendedAt:
                            streamState.UpdateLeaseExpiry(serverEvent.DeliveryId, extendedAt);
                            LogDeliveryLeaseExtended(_logger, session.Endpoint.EndpointName, serverEvent.DeliveryId, extendedAt);
                            break;

                        case ConsumeServerEventKind.Delivery when serverEvent.Delivery is { } delivery:
                            var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            session.InFlightTasks[delivery.DeliveryId] = completion.Task;
                            streamState.InFlightTasks[delivery.DeliveryId] = completion.Task;
                            _ = ProcessDeliveryTrackedAsync(
                                session,
                                stream,
                                streamState,
                                delivery,
                                completion,
                                stopAcceptingToken,
                                streamAbortCts.Token);
                            break;
                    }
                }

                // Stream ended cleanly (e.g., server draining/restarting); reconnect unless client is stopping
                if (stopAcceptingToken.IsCancellationRequested)
                {
                    await WaitForStreamInFlightTasksAsync(streamState, abortExecutionToken).ConfigureAwait(false);
                    break;
                }

                LogStreamClosedByServer(_logger, session.Endpoint.EndpointName);
            }
            catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested || abortExecutionToken.IsCancellationRequested)
            {
                await WaitForStreamInFlightTasksAsync(streamState, CancellationToken.None).ConfigureAwait(false);
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                streamFailed = true;
                if (stopAcceptingToken.IsCancellationRequested)
                {
                    await streamAbortCts.CancelAsync().ConfigureAwait(false);
                    await WaitForStreamInFlightTasksAsync(streamState, CancellationToken.None).ConfigureAwait(false);
                    break;
                }

                LogStreamError(_logger, session.Endpoint.EndpointName, ex);
            }

            if (!stopAcceptingToken.IsCancellationRequested || streamFailed)
            {
                await streamAbortCts.CancelAsync().ConfigureAwait(false);
                await WaitForStreamInFlightTasksAsync(streamState, abortExecutionToken).ConfigureAwait(false);
            }

            // Dispose broken/closed stream and transition to Reconnecting on next iteration
            TransitionAndUpdateMetrics(session, EndpointStreamState.Reconnecting);

            IBrokerConsumeStream? broken = session.SwapStream(null);
            if (broken is not null)
            {
                await broken.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task WaitForStreamInFlightTasksAsync(StreamRuntimeState streamState, CancellationToken cancellationToken)
    {
        Task[] inFlight = [.. streamState.InFlightTasks.Values];
        if (inFlight.Length == 0)
        {
            return;
        }

        using var timeoutCts = new CancellationTokenSource(StreamCloseGraceTimeout, _timeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            await Task.WhenAll(inFlight).WaitAsync(linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Bounded cleanup wait elapsed or host aborted.
        }
    }

    private async Task ProcessDeliveryTrackedAsync(
        EndpointStreamSession session,
        IBrokerConsumeStream stream,
        StreamRuntimeState streamState,
        ReceivedClientDelivery delivery,
        TaskCompletionSource completion,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        try
        {
            await ProcessDeliveryAsync(session, stream, streamState, delivery, stopAcceptingToken, streamAbortToken)
                .ConfigureAwait(false);
        }
        finally
        {
            session.InFlightTasks.TryRemove(delivery.DeliveryId, out _);
            streamState.InFlightTasks.TryRemove(delivery.DeliveryId, out _);
            completion.TrySetResult();
        }
    }

    private async Task ProcessDeliveryAsync(
        EndpointStreamSession session,
        IBrokerConsumeStream stream,
        StreamRuntimeState streamState,
        ReceivedClientDelivery delivery,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        streamState.RegisterDelivery(delivery.DeliveryId, delivery.BrokerInfo.LeaseExpiresAt);
        try
        {
            DeliverySettlementRequest settlement;
            using var heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(streamAbortToken);
            Task? heartbeatTask = StartDeliveryHeartbeatLoopIfEnabled(stream, streamState, delivery, heartbeatCts.Token);
            try
            {
                settlement = await _dispatcher
                    .DispatchAsync(session.Endpoint, delivery, streamAbortToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                await heartbeatCts.CancelAsync().ConfigureAwait(false);
                if (heartbeatTask is not null)
                {
                    try
                    {
                        await heartbeatTask.ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        // Expected once consumer finishes.
                    }
                }
            }

            await stream.SendSettlementAsync(settlement, streamAbortToken).ConfigureAwait(false);

            if (settlement.IsAck)
            {
                if (settlement.DownstreamSends is not null)
                {
                    foreach (OutgoingTransportMessage send in settlement.DownstreamSends)
                    {
                        ServiceBrokerMetrics.RecordMessageSent(send.EndpointName, ServiceBrokerDiagnostics.Components.Client);
                    }
                }

                if (settlement.DownstreamPublishes is not null)
                {
                    foreach (OutgoingTransportMessage pub in settlement.DownstreamPublishes)
                    {
                        if (pub.MessageTypes.Count > 0)
                        {
                            ServiceBrokerMetrics.RecordMessagePublished(pub.MessageTypes[0], ServiceBrokerDiagnostics.Components.Client);
                        }
                    }
                }
            }

            // Only replenish flow-control credit if not shutting down, draining, or dropped
            if (!stopAcceptingToken.IsCancellationRequested
                && !streamState.IsDraining
                && !streamAbortToken.IsCancellationRequested)
            {
                using var creditGrantCts = CancellationTokenSource.CreateLinkedTokenSource(stopAcceptingToken, streamAbortToken);
                await stream.GrantCreditsAsync(1, creditGrantCts.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested || streamAbortToken.IsCancellationRequested)
        {
            // Aborted after ShutdownTimeout, graceful stop during credit replenishment, or stream drop.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogDeliveryProcessingError(_logger, session.Endpoint.EndpointName, delivery.DeliveryId, ex);
        }
        finally
        {
            streamState.UnregisterDelivery(delivery.DeliveryId);
        }
    }

    private Task? StartDeliveryHeartbeatLoopIfEnabled(
        IBrokerConsumeStream stream,
        StreamRuntimeState streamState,
        ReceivedClientDelivery delivery,
        CancellationToken cancellationToken)
    {
        TimeSpan configured = _config.Options.DeliveryLeaseHeartbeatInterval;
        if (configured == Timeout.InfiniteTimeSpan || configured <= TimeSpan.Zero)
        {
            return null;
        }

        return RunDeliveryHeartbeatLoopAsync(
            stream,
            streamState,
            delivery.DeliveryId,
            delivery.BrokerInfo.LeaseExpiresAt,
            configured,
            cancellationToken);
    }

    private async Task RunDeliveryHeartbeatLoopAsync(
        IBrokerConsumeStream stream,
        StreamRuntimeState streamState,
        string deliveryId,
        DateTimeOffset initialLeaseExpiresAt,
        TimeSpan configuredInterval,
        CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                TimeSpan interval = ComputeHeartbeatInterval(streamState, deliveryId, initialLeaseExpiresAt, configuredInterval);
                await Task.Delay(interval, _timeProvider, cancellationToken).ConfigureAwait(false);
                await stream.SendHeartbeatAsync(deliveryId, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Normal completion once consumer settles.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Stream dropped; supervisor loop handles reconnect and Service rolls back unsettled SQL tx.
            _ = ex;
        }
    }

    private TimeSpan ComputeHeartbeatInterval(
        StreamRuntimeState streamState,
        string deliveryId,
        DateTimeOffset fallbackLeaseExpiresAt,
        TimeSpan configured)
    {
        DateTimeOffset leaseExpiresAt = streamState.TryGetLeaseExpiry(deliveryId) ?? fallbackLeaseExpiresAt;
        TimeSpan remaining = leaseExpiresAt - _timeProvider.GetUtcNow();
        if (remaining > TimeSpan.Zero && remaining < configured * AdaptiveHeartbeatLeaseMultiplier)
        {
            TimeSpan clamped = TimeSpan.FromMilliseconds(Math.Max(MinAdaptiveHeartbeatIntervalMs, remaining.TotalMilliseconds / AdaptiveHeartbeatLeaseDivisor));
            return clamped < configured ? clamped : configured;
        }

        return configured;
    }

    private static async Task ObserveAndDisposeLateOpenStreamAsync(Task<IBrokerConsumeStream> openTask)
    {
        try
        {
            IBrokerConsumeStream lateStream = await openTask.ConfigureAwait(false);
            await lateStream.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Observed late failure after shutdown/cancellation.
        }
    }

    private static async Task SafeSendDrainAsync(IBrokerConsumeStream? stream)
    {
        if (stream is null)
        {
            return;
        }

        try
        {
            await stream.SendDrainAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Stream already closed or cancelled.
        }
    }

    private static async Task SafeCompleteRequestsAsync(IBrokerConsumeStream? stream)
    {
        if (stream is null)
        {
            return;
        }

        try
        {
            await stream.CompleteRequestsAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Stream already closed or cancelled.
        }
    }

    [LoggerMessage(
        EventId = 2005,
        Level = LogLevel.Warning,
        Message = "Endpoint '{EndpointName}' immediate retry total max delay ({TotalDelaySeconds}s) exceeds 30s; consider moving longer waits to Tier 2 UseDelayedRedelivery to avoid holding broker SQL transactions open.")]
    private static partial void LogLongImmediateRetryDelayWarning(ILogger logger, string endpointName, int totalDelaySeconds);

    [LoggerMessage(
        EventId = 1001,
        EventName = "BusStarted",
        Level = LogLevel.Information,
        Message = "ServiceBroker.Net.Client '{ApplicationName}' started with {EndpointCount} active receive endpoint(s).")]
    private static partial void LogClientStarted(ILogger logger, string applicationName, int endpointCount);

    [LoggerMessage(
        EventId = 1011,
        EventName = "PayloadLoggingEnabledWarning",
        Level = LogLevel.Warning,
        Message = "ServiceBroker.Net.Client '{ApplicationName}' has LogMessagePayloads enabled; disable this diagnostic option in production to prevent sensitive data leakage (NFR-011).")]
    private static partial void LogPayloadLoggingEnabledWarning(ILogger logger, string applicationName);

    [LoggerMessage(
        EventId = 4001,
        EventName = "TransientOutageDetected",
        Level = LogLevel.Warning,
        Message = "gRPC ConsumeStream for endpoint '{EndpointName}' encountered a transport outage.")]
    private static partial void LogStreamError(ILogger logger, string endpointName, Exception exception);

    [LoggerMessage(
        EventId = 4003,
        Level = LogLevel.Warning,
        Message = "gRPC ConsumeStream for endpoint '{EndpointName}' was closed by ServiceBroker.Net.Service; scheduling reconnect.")]
    private static partial void LogStreamClosedByServer(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = 4004,
        Level = LogLevel.Warning,
        Message = "Reconnecting gRPC ConsumeStream for endpoint '{EndpointName}' (attempt {Attempt}) in {DelayMs} ms.")]
    private static partial void LogReconnectAttempt(ILogger logger, string endpointName, int attempt, int delayMs);

    [LoggerMessage(
        EventId = 4002,
        EventName = "ConnectivityRecovered",
        Level = LogLevel.Information,
        Message = "gRPC ConsumeStream for endpoint '{EndpointName}' recovered connectivity cleanly.")]
    private static partial void LogConnectivityRecovered(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = 3003,
        Level = LogLevel.Error,
        Message = "Failed to settle delivery '{DeliveryId}' on endpoint '{EndpointName}'.")]
    private static partial void LogDeliveryProcessingError(ILogger logger, string endpointName, string deliveryId, Exception exception);

    [LoggerMessage(
        EventId = 4005,
        EventName = "ServerDrainingReceived",
        Level = LogLevel.Warning,
        Message = "Server signalled draining on endpoint '{EndpointName}' ({Reason}); pausing credit replenishment.")]
    private static partial void LogServerDrainingReceived(ILogger logger, string endpointName, string reason);

    [LoggerMessage(
        EventId = 2006,
        EventName = "DeliveryLeaseExtended",
        Level = LogLevel.Debug,
        Message = "Extended delivery lease for '{DeliveryId}' on endpoint '{EndpointName}' until {NewLeaseExpiresAt:O}.")]
    private static partial void LogDeliveryLeaseExtended(ILogger logger, string endpointName, string deliveryId, DateTimeOffset newLeaseExpiresAt);

    private static void TransitionAndUpdateMetrics(EndpointStreamSession session, EndpointStreamState next)
    {
        EndpointStreamState previous = session.TransitionState(next);
        if (previous == EndpointStreamState.Connected && next != EndpointStreamState.Connected)
        {
            ServiceBrokerMetrics.AdjustActiveGrpcStreams(session.Endpoint.EndpointName, ServiceBrokerDiagnostics.Components.Client, -1);
        }
    }

    private sealed class EndpointStreamSession(
        ClientEndpointRegistration endpoint,
        IBrokerConsumeStream? initialStream,
        EndpointStreamState initialState)
    {
        private IBrokerConsumeStream? _currentStream = initialStream;
        private int _state = (int)initialState;

        public ClientEndpointRegistration Endpoint { get; } = endpoint;
        public IBrokerConsumeStream? CurrentStream => Volatile.Read(ref _currentStream);
        public EndpointStreamState State => (EndpointStreamState)Volatile.Read(ref _state);
        public ConcurrentDictionary<string, Task> InFlightTasks { get; } = new(StringComparer.Ordinal);
        public Task? PumpTask { get; set; }

        public EndpointStreamState TransitionState(EndpointStreamState next) =>
            (EndpointStreamState)Interlocked.Exchange(ref _state, (int)next);

        public bool TryTransitionState(EndpointStreamState expected, EndpointStreamState next) =>
            Interlocked.CompareExchange(ref _state, (int)next, (int)expected) == (int)expected;

        public IBrokerConsumeStream? SwapStream(IBrokerConsumeStream? replacement) =>
            Interlocked.Exchange(ref _currentStream, replacement);
    }

    private sealed class StreamRuntimeState
    {
        private int _draining;

        public bool IsDraining => Volatile.Read(ref _draining) != 0;
        public ConcurrentDictionary<string, Task> InFlightTasks { get; } = new(StringComparer.Ordinal);
        private ConcurrentDictionary<string, long> DeliveryLeaseExpiryTicks { get; } = new(StringComparer.Ordinal);

        public void MarkDraining() => Interlocked.Exchange(ref _draining, 1);

        public void RegisterDelivery(string deliveryId, DateTimeOffset leaseExpiresAt) =>
            DeliveryLeaseExpiryTicks.AddOrUpdate(
                deliveryId,
                static (_, ticks) => ticks,
                static (_, current, ticks) => Math.Max(current, ticks),
                leaseExpiresAt.UtcTicks);

        public void UpdateLeaseExpiry(string deliveryId, DateTimeOffset newLeaseExpiresAt) =>
            DeliveryLeaseExpiryTicks.AddOrUpdate(
                deliveryId,
                static (_, ticks) => ticks,
                static (_, current, ticks) => Math.Max(current, ticks),
                newLeaseExpiresAt.UtcTicks);

        public DateTimeOffset? TryGetLeaseExpiry(string deliveryId) =>
            DeliveryLeaseExpiryTicks.TryGetValue(deliveryId, out long ticks)
                ? new DateTimeOffset(ticks, TimeSpan.Zero)
                : null;

        public void UnregisterDelivery(string deliveryId) =>
            DeliveryLeaseExpiryTicks.TryRemove(deliveryId, out _);
    }
}
