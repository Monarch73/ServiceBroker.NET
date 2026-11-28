using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Hosted background service managing endpoint registration, bidirectional gRPC <c>ConsumeStream</c> loops,
/// automatic jittered exponential reconnect on broker outage (<c>FR-024</c>, <c>FR-045</c>, <c>NFR-003</c>),
/// in-flight message tracking, and graceful shutdown draining (<c>FR-018</c>, <c>NFR-019</c>).
/// </summary>
internal sealed partial class ServiceBrokerClientHostedService : IHostedService, IDisposable
{
    private readonly ClientConfigurationSnapshot _config;
    private readonly IBrokerGrpcTransport _transport;
    private readonly MessageDispatcher _dispatcher;
    private readonly ILogger<ServiceBrokerClientHostedService> _logger;
    private readonly TimeProvider _timeProvider;

    private readonly List<EndpointStreamSession> _sessions = [];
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

    public EndpointStreamState GetEndpointState(string endpointName)
    {
        EndpointStreamSession? session = _sessions.FirstOrDefault(
            s => string.Equals(s.Endpoint.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase));
        return session?.State ?? EndpointStreamState.Stopped;
    }

    public IReadOnlyDictionary<string, EndpointStreamState> GetEndpointStates()
    {
        var result = new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase);
        foreach (EndpointStreamSession session in _sessions)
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

        foreach (ClientEndpointRegistration endpoint in _config.Endpoints)
        {
            TimeSpan maxImmediateDelay = endpoint.ImmediateRetryPolicy.ComputeMaxTotalDelay();
            if (maxImmediateDelay > TimeSpan.FromSeconds(30))
            {
                LogLongImmediateRetryDelayWarning(_logger, endpoint.EndpointName, (int)maxImmediateDelay.TotalSeconds);
            }

            await _transport.RegisterEndpointAsync(endpoint, cancellationToken).ConfigureAwait(false);

            IBrokerConsumeStream stream = await _transport
                .OpenConsumeStreamAsync(endpoint, _abortExecutionCts.Token)
                .ConfigureAwait(false);

            var session = new EndpointStreamSession(endpoint, stream)
            {
                State = EndpointStreamState.Connected,
            };
            ServiceBrokerMetrics.AdjustActiveGrpcStreams(endpoint.EndpointName, "client", +1);
            session.PumpTask = RunEndpointSupervisorAsync(session, _stopAcceptingCts.Token, _abortExecutionCts.Token);
            _sessions.Add(session);
        }

        LogClientStarted(_logger, _config.Options.ApplicationName, _config.Endpoints.Count);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_sessions.Count == 0)
        {
            return;
        }

        // 1. Stop accepting new deliveries & cancel any reconnect wait loops immediately (<= 2s idle SLA, NFR-019)
        if (_stopAcceptingCts is not null)
        {
            await _stopAcceptingCts.CancelAsync().ConfigureAwait(false);
        }

        await Task.WhenAll(_sessions.Select(static s => SafeSendDrainAsync(s.CurrentStream))).ConfigureAwait(false);

        // 2. Allow in-flight consumer executions to finish and transmit their ACK up to ShutdownTimeout (FR-018)
        Task[] inFlightSnapshots = _sessions.SelectMany(static s => s.InFlightTasks.Values).ToArray();
        if (inFlightSnapshots.Length > 0)
        {
            using var drainTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            drainTimeoutCts.CancelAfter(_config.Options.ShutdownTimeout);
            try
            {
                await Task.WhenAll(inFlightSnapshots).WaitAsync(drainTimeoutCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                if (_abortExecutionCts is not null)
                {
                    await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
                }
            }
        }

        // 3. Half-close client request streams cleanly so Service processes all queued ACKs & commits SQL txs before closing
        await Task.WhenAll(_sessions.Select(static s => SafeCompleteRequestsAsync(s.CurrentStream))).ConfigureAwait(false);

        Task[] pumpTasks = _sessions
            .Where(static s => s.PumpTask is not null)
            .Select(static s => s.PumpTask!)
            .ToArray();

        if (pumpTasks.Length > 0)
        {
            using var closeGraceCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            closeGraceCts.CancelAfter(TimeSpan.FromSeconds(5));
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

        if (_abortExecutionCts is not null)
        {
            await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
        }

        foreach (EndpointStreamSession session in _sessions)
        {
            bool wasConnected = session.State == EndpointStreamState.Connected;
            session.State = EndpointStreamState.Stopped;
            if (wasConnected)
            {
                ServiceBrokerMetrics.AdjustActiveGrpcStreams(session.Endpoint.EndpointName, "client", -1);
            }

            IBrokerConsumeStream? stream = session.SwapStream(null);
            if (stream is not null)
            {
                await stream.DisposeAsync().ConfigureAwait(false);
            }

            if (session.PumpTask is not null)
            {
                try
                {
                    await session.PumpTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected on shutdown.
                }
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
                session.State = EndpointStreamState.Reconnecting;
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
                    IBrokerConsumeStream reconnected = await _transport
                        .OpenConsumeStreamAsync(session.Endpoint, abortExecutionToken)
                        .ConfigureAwait(false);

                    session.SwapStream(reconnected);
                    session.State = EndpointStreamState.Connected;
                    ServiceBrokerMetrics.AdjustActiveGrpcStreams(session.Endpoint.EndpointName, "client", +1);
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

            try
            {
                await foreach (ReceivedClientDelivery delivery in stream
                    .ReadDeliveriesAsync(abortExecutionToken)
                    .ConfigureAwait(false))
                {
                    var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    session.InFlightTasks[delivery.DeliveryId] = completion.Task;
                    _ = ProcessDeliveryTrackedAsync(session, stream, delivery, completion, stopAcceptingToken, abortExecutionToken);
                }

                // Stream ended cleanly (e.g., server draining/restarting); reconnect unless client is stopping
                if (stopAcceptingToken.IsCancellationRequested)
                {
                    break;
                }

                LogStreamClosedByServer(_logger, session.Endpoint.EndpointName);
            }
            catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested || abortExecutionToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                if (stopAcceptingToken.IsCancellationRequested)
                {
                    break;
                }

                LogStreamError(_logger, session.Endpoint.EndpointName, ex);
            }

            // Dispose broken/closed stream and transition to Reconnecting on next iteration
            bool wasConnected = session.State == EndpointStreamState.Connected;
            session.State = EndpointStreamState.Reconnecting;
            if (wasConnected)
            {
                ServiceBrokerMetrics.AdjustActiveGrpcStreams(session.Endpoint.EndpointName, "client", -1);
            }

            IBrokerConsumeStream? broken = session.SwapStream(null);
            if (broken is not null)
            {
                await broken.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task ProcessDeliveryTrackedAsync(
        EndpointStreamSession session,
        IBrokerConsumeStream stream,
        ReceivedClientDelivery delivery,
        TaskCompletionSource completion,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        try
        {
            await ProcessDeliveryAsync(session, stream, delivery, stopAcceptingToken, abortExecutionToken).ConfigureAwait(false);
        }
        finally
        {
            session.InFlightTasks.TryRemove(delivery.DeliveryId, out _);
            completion.TrySetResult();
        }
    }

    private async Task ProcessDeliveryAsync(
        EndpointStreamSession session,
        IBrokerConsumeStream stream,
        ReceivedClientDelivery delivery,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        try
        {
            DeliverySettlementRequest settlement;
            using var heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(abortExecutionToken);
            Task? heartbeatTask = StartDeliveryHeartbeatLoopIfEnabled(stream, delivery, heartbeatCts.Token);
            try
            {
                settlement = await _dispatcher
                    .DispatchAsync(session.Endpoint, delivery, abortExecutionToken)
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

            await stream.SendSettlementAsync(settlement, abortExecutionToken).ConfigureAwait(false);

            // Only replenish flow-control credit if not shutting down
            if (!stopAcceptingToken.IsCancellationRequested)
            {
                await stream.GrantCreditsAsync(1, stopAcceptingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (abortExecutionToken.IsCancellationRequested)
        {
            // Aborted after ShutdownTimeout; Service rolls back SQL tx cleanly.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogDeliveryProcessingError(_logger, session.Endpoint.EndpointName, delivery.DeliveryId, ex);
        }
    }

    private Task? StartDeliveryHeartbeatLoopIfEnabled(
        IBrokerConsumeStream stream,
        ReceivedClientDelivery delivery,
        CancellationToken cancellationToken)
    {
        TimeSpan configured = _config.Options.DeliveryLeaseHeartbeatInterval;
        if (configured == Timeout.InfiniteTimeSpan || configured <= TimeSpan.Zero)
        {
            return null;
        }

        // Auto-clamp heartbeat cadence to 1/3 of server's granted lease if the server lease is shorter than 2 * configured
        TimeSpan effectiveInterval = configured;
        TimeSpan leaseDuration = delivery.BrokerInfo.LeaseExpiresAt - _timeProvider.GetUtcNow();
        if (leaseDuration > TimeSpan.Zero && leaseDuration < configured * 2)
        {
            TimeSpan clamped = TimeSpan.FromMilliseconds(Math.Max(100, leaseDuration.TotalMilliseconds / 3.0));
            if (clamped < effectiveInterval)
            {
                effectiveInterval = clamped;
            }
        }

        return RunDeliveryHeartbeatLoopAsync(stream, delivery.DeliveryId, effectiveInterval, cancellationToken);
    }

    private async Task RunDeliveryHeartbeatLoopAsync(
        IBrokerConsumeStream stream,
        string deliveryId,
        TimeSpan interval,
        CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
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

    private sealed class EndpointStreamSession(ClientEndpointRegistration endpoint, IBrokerConsumeStream? initialStream)
    {
        private IBrokerConsumeStream? _currentStream = initialStream;

        public ClientEndpointRegistration Endpoint { get; } = endpoint;
        public IBrokerConsumeStream? CurrentStream => Volatile.Read(ref _currentStream);
        public EndpointStreamState State { get; set; }
        public ConcurrentDictionary<string, Task> InFlightTasks { get; } = new(StringComparer.Ordinal);
        public Task? PumpTask { get; set; }

        public IBrokerConsumeStream? SwapStream(IBrokerConsumeStream? replacement) =>
            Interlocked.Exchange(ref _currentStream, replacement);
    }
}
