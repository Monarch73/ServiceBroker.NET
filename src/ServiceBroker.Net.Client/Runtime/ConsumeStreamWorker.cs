using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Supervises a single endpoint's bidirectional gRPC <c>ConsumeStream</c> lifecycle, including
/// initial connection, jittered reconnect backoff, event pumping, abrupt drop cancellation,
/// graceful request half-closing, and stream disposal.
/// </summary>
internal sealed partial class ConsumeStreamWorker
{
    internal static readonly TimeSpan StreamCloseGraceTimeout = TimeSpan.FromSeconds(5);

    private readonly ClientEndpointRegistration _endpoint;
    private readonly IBrokerGrpcTransport _transport;
    private readonly DeliveryExecutionCoordinator _deliveryCoordinator;
    private readonly EndpointStreamStateTracker _stateTracker;
    private readonly TimeSpan _reconnectMinDelay;
    private readonly TimeSpan _reconnectMaxDelay;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly EndpointResiliencePipeline _resiliencePipeline;
    private readonly ConcurrentDictionary<string, Task> _inFlightTasks = new(StringComparer.Ordinal);
    private readonly Lock _killSwitchApplyGate = new();

    private IBrokerConsumeStream? _currentStream;
    private StreamDeliveryTracker? _activeTracker;
    private StreamBatchCoordinator? _activeBatchCoordinator;
    private int _lastFailureWasAuthorizationDenied;

    public ConsumeStreamWorker(
        ClientEndpointRegistration endpoint,
        IBrokerGrpcTransport transport,
        DeliveryExecutionCoordinator deliveryCoordinator,
        EndpointStreamStateTracker stateTracker,
        TimeSpan reconnectMinDelay,
        TimeSpan reconnectMaxDelay,
        TimeProvider timeProvider,
        ILogger logger,
        EndpointResiliencePipeline? resiliencePipeline = null)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(deliveryCoordinator);
        ArgumentNullException.ThrowIfNull(stateTracker);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _endpoint = endpoint;
        _transport = transport;
        _deliveryCoordinator = deliveryCoordinator;
        _stateTracker = stateTracker;
        _reconnectMinDelay = reconnectMinDelay;
        _reconnectMaxDelay = reconnectMaxDelay;
        _timeProvider = timeProvider;
        _logger = logger;
        _resiliencePipeline = resiliencePipeline ?? EndpointResiliencePipeline.Empty;
    }

    public ClientEndpointRegistration Endpoint => _endpoint;

    public Task? PumpTask { get; private set; }

    public async Task ConnectInitialAsync(CancellationToken abortExecutionToken, CancellationToken startupToken)
    {
        IBrokerConsumeStream? initialStream = null;
        try
        {
            await _transport.RegisterEndpointAsync(_endpoint, startupToken).ConfigureAwait(false);
            initialStream = await _transport
                .OpenConsumeStreamAsync(_endpoint, abortExecutionToken, startupToken)
                .ConfigureAwait(false);
        }
        catch (ServiceBrokerConfigurationException ex) when (_endpoint.IsTemporary)
        {
            LogTemporaryEndpointValidationRejected(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
            throw;
        }
        catch (TemporaryEndpointLimitExceededException ex) when (_endpoint.IsTemporary)
        {
            LogTemporaryEndpointValidationRejected(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
            throw;
        }
        catch (ServiceBrokerConfigurationException ex) when (_endpoint.HasBatchConsumers)
        {
            LogStreamError(_logger, _endpoint.EndpointName, ex);
            throw;
        }
        catch (BrokerAuthorizationException ex)
        {
            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 1);
            LogAuthorizationDenied(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
        }
        catch (BrokerAuthenticationException ex)
        {
            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 0);
            LogAuthenticationFailed(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException
            and not OperationCanceledException
            and not ServiceBrokerConfigurationException
            and not TemporaryEndpointLimitExceededException)
        {
            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 0);
            LogStreamError(_logger, _endpoint.EndpointName, ex);
        }

        EndpointStreamState initialState = initialStream is not null
            ? EndpointStreamState.Connected
            : EndpointStreamState.Reconnecting;
        _stateTracker.SetInitialState(_endpoint.EndpointName, initialState);
        if (initialState == EndpointStreamState.Connected)
        {
            ServiceBrokerMetrics.AdjustActiveGrpcStreams(_endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Client, +1);
            Interlocked.Exchange(ref _currentStream, initialStream);
        }
    }

    public void StartSupervisor(CancellationToken stopAcceptingToken, CancellationToken abortExecutionToken)
    {
        PumpTask = RunSupervisorLoopAsync(stopAcceptingToken, abortExecutionToken);
    }

    public ICollection<Task> SnapshotInFlightTasks() => _inFlightTasks.Values;

    public Task SendDrainAsync()
    {
        Task flushTask = Volatile.Read(ref _activeBatchCoordinator)?.FlushAllAsync(
            BatchCompletionMode.Shutdown,
            closeCollectors: false) ?? Task.CompletedTask;
        Task drainTask = SafeSendDrainAsync(Volatile.Read(ref _currentStream));
        return Task.WhenAll(flushTask, drainTask);
    }

    public Task CompleteRequestsAsync()
    {
        Volatile.Read(ref _activeTracker)?.MarkRequestsClosing();
        return SafeCompleteRequestsAsync(Volatile.Read(ref _currentStream));
    }

    public Task AwaitPumpExitAsync() => PumpTask ?? Task.CompletedTask;

    public async Task FinalizeAsync()
    {
        TransitionState(EndpointStreamState.Stopped);

        IBrokerConsumeStream? stream = Interlocked.Exchange(ref _currentStream, null);
        if (stream is not null)
        {
            await stream.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task RunSupervisorLoopAsync(CancellationToken stopAcceptingToken, CancellationToken abortExecutionToken)
    {
        int reconnectAttempt = 0;

        while (!stopAcceptingToken.IsCancellationRequested)
        {
            IBrokerConsumeStream? activeStream = Volatile.Read(ref _currentStream);
            if (activeStream is null)
            {
                TransitionState(EndpointStreamState.Reconnecting);
                int attemptIndex = reconnectAttempt++;

                (IBrokerConsumeStream? reconnected, bool shouldExit) = await TryReconnectStreamAsync(
                    attemptIndex,
                    stopAcceptingToken,
                    abortExecutionToken).ConfigureAwait(false);

                if (shouldExit)
                {
                    break;
                }

                if (reconnected is null)
                {
                    continue;
                }

                reconnectAttempt = 0;
                LogConnectivityRecovered(_logger, _endpoint.EndpointName);
                activeStream = reconnected;
            }

            bool shouldContinue = await PumpStreamEventsAsync(activeStream, stopAcceptingToken, abortExecutionToken)
                .ConfigureAwait(false);
            if (!shouldContinue)
            {
                break;
            }
        }
    }

    private async Task<(IBrokerConsumeStream? Stream, bool ShouldExit)> TryReconnectStreamAsync(
        int attemptIndex,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        TimeSpan delay = Volatile.Read(ref _lastFailureWasAuthorizationDenied) != 0
            ? _reconnectMaxDelay
            : ClientReconnectBackoff.ComputeDelay(attemptIndex, _reconnectMinDelay, _reconnectMaxDelay);
        LogReconnectAttempt(_logger, _endpoint.EndpointName, attemptIndex + 1, (long)delay.TotalMilliseconds);

        try
        {
            if (_resiliencePipeline.KillSwitch is { } killSwitch && killSwitch.State == KillSwitchState.Open)
            {
                await killSwitch.WaitUntilReconnectAllowedAsync(stopAcceptingToken).ConfigureAwait(false);
            }
            else
            {
                await Task.Delay(delay, _timeProvider, stopAcceptingToken).ConfigureAwait(false);
            }

            // Replay RegisterEndpoint idempotently and reopen ConsumeStream with fresh credits (SPEC-08 §7.2)
            await _transport.RegisterEndpointAsync(_endpoint, stopAcceptingToken).ConfigureAwait(false);
            Task<IBrokerConsumeStream> openTask = _transport.OpenConsumeStreamAsync(
                _endpoint,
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
                return (null, true);
            }

            if (stopAcceptingToken.IsCancellationRequested ||
                !_stateTracker.TryTransitionState(_endpoint.EndpointName, EndpointStreamState.Reconnecting, EndpointStreamState.Connected))
            {
                await reconnected.DisposeAsync().ConfigureAwait(false);
                return (null, true);
            }

            ServiceBrokerMetrics.AdjustActiveGrpcStreams(_endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Client, +1);
            Interlocked.Exchange(ref _currentStream, reconnected);
            if (stopAcceptingToken.IsCancellationRequested)
            {
                await SafeSendDrainAsync(reconnected).ConfigureAwait(false);
                await CompleteRequestsAsync().ConfigureAwait(false);
                return (null, true);
            }

            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 0);
            return (reconnected, false);
        }
        catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested)
        {
            return (null, true);
        }
        catch (BrokerAuthorizationException ex)
        {
            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 1);
            LogAuthorizationDenied(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
            return (null, false);
        }
        catch (BrokerAuthenticationException ex)
        {
            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 0);
            LogAuthenticationFailed(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
            return (null, false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 0);
            LogStreamError(_logger, _endpoint.EndpointName, ex);
            return (null, false);
        }
    }

    private async Task<bool> PumpStreamEventsAsync(
        IBrokerConsumeStream activeStream,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        bool shouldExit = false;
        bool cancelStreamAbort = true;
        CancellationToken inFlightWaitToken = CancellationToken.None;
        var deliveryTracker = new StreamDeliveryTracker();
        Interlocked.Exchange(ref _activeTracker, deliveryTracker);
        using var streamAbortCts = CancellationTokenSource.CreateLinkedTokenSource(abortExecutionToken);
        KillSwitchCoordinator? killSwitch = _resiliencePipeline.KillSwitch;
        StreamBatchCoordinator? batchCoordinator = _endpoint.HasBatchConsumers
            ? new StreamBatchCoordinator(
                _endpoint,
                activeStream,
                deliveryTracker,
                _deliveryCoordinator,
                _timeProvider,
                _logger,
                stopAcceptingToken,
                streamAbortCts.Token)
            : null;
        if (batchCoordinator is not null)
        {
            Interlocked.Exchange(ref _activeBatchCoordinator, batchCoordinator);
        }

        try
        {
            if (killSwitch is not null)
            {
                killSwitch.AttachStreamProbeCallback(
                    (credits, ct) => activeStream.GrantCreditsAsync(credits, ct),
                    _ => ApplyKillSwitchState(),
                    dispatchProbeCredit: false);
                ApplyKillSwitchState();
            }

            await ReadStreamEventsAsync(activeStream, deliveryTracker, batchCoordinator, stopAcceptingToken, abortExecutionToken, streamAbortCts.Token)
                .ConfigureAwait(false);

            // Stream ended cleanly (e.g., server draining/restarting); reconnect unless client is stopping
            if (stopAcceptingToken.IsCancellationRequested)
            {
                cancelStreamAbort = false;
                inFlightWaitToken = abortExecutionToken;
                shouldExit = true;
                return false;
            }

            LogStreamClosedByServer(_logger, _endpoint.EndpointName);
        }
        catch (OperationCanceledException) when (stopAcceptingToken.IsCancellationRequested || abortExecutionToken.IsCancellationRequested)
        {
            cancelStreamAbort = false;
            inFlightWaitToken = CancellationToken.None;
            shouldExit = true;
            return false;
        }
        catch (BrokerAuthorizationException ex)
        {
            if (stopAcceptingToken.IsCancellationRequested)
            {
                cancelStreamAbort = true;
                inFlightWaitToken = CancellationToken.None;
                shouldExit = true;
                return false;
            }

            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 1);
            LogAuthorizationDenied(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
        }
        catch (BrokerAuthenticationException ex)
        {
            if (stopAcceptingToken.IsCancellationRequested)
            {
                cancelStreamAbort = true;
                inFlightWaitToken = CancellationToken.None;
                shouldExit = true;
                return false;
            }

            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 0);
            LogAuthenticationFailed(_logger, _endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (stopAcceptingToken.IsCancellationRequested)
            {
                cancelStreamAbort = true;
                inFlightWaitToken = CancellationToken.None;
                shouldExit = true;
                return false;
            }

            Volatile.Write(ref _lastFailureWasAuthorizationDenied, 0);
            LogStreamError(_logger, _endpoint.EndpointName, ex);
        }
        finally
        {
            killSwitch?.DetachStream();

            if (batchCoordinator is not null)
            {
                Interlocked.CompareExchange(ref _activeBatchCoordinator, null, batchCoordinator);
                if (cancelStreamAbort)
                {
                    await streamAbortCts.CancelAsync().ConfigureAwait(false);
                    await batchCoordinator.AbortAsync().ConfigureAwait(false);
                }
                else
                {
                    await batchCoordinator
                        .FlushAllAsync(BatchCompletionMode.Shutdown, closeCollectors: true, inFlightWaitToken)
                        .ConfigureAwait(false);
                }

                await batchCoordinator.DisposeAsync().ConfigureAwait(false);
            }
            else if (cancelStreamAbort)
            {
                await streamAbortCts.CancelAsync().ConfigureAwait(false);
            }

            await deliveryTracker.WaitForInFlightAsync(StreamCloseGraceTimeout, _timeProvider, inFlightWaitToken).ConfigureAwait(false);
            Interlocked.CompareExchange(ref _activeTracker, null, deliveryTracker);

            if (!shouldExit)
            {
                TransitionState(EndpointStreamState.Reconnecting);

                IBrokerConsumeStream? broken = Interlocked.Exchange(ref _currentStream, null);
                if (broken is not null)
                {
                    await broken.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        return true;
    }

    private async Task ReadStreamEventsAsync(
        IBrokerConsumeStream activeStream,
        StreamDeliveryTracker deliveryTracker,
        StreamBatchCoordinator? batchCoordinator,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken,
        CancellationToken streamAbortToken)
    {
        await foreach (ConsumeServerEvent serverEvent in activeStream
            .ReadEventsAsync(abortExecutionToken)
            .ConfigureAwait(false))
        {
            switch (serverEvent.Kind)
            {
                case ConsumeServerEventKind.ServerDraining:
                    deliveryTracker.MarkDraining();
                    LogServerDrainingReceived(_logger, _endpoint.EndpointName, serverEvent.DrainingReason ?? string.Empty);
                    if (batchCoordinator is not null)
                    {
                        await batchCoordinator
                            .FlushAllAsync(BatchCompletionMode.Shutdown, closeCollectors: false, streamAbortToken)
                            .ConfigureAwait(false);
                    }

                    break;

                case ConsumeServerEventKind.LeaseExtended when serverEvent.DeliveryId is not null && serverEvent.NewLeaseExpiresAt is { } extendedAt:
                    deliveryTracker.RecordLeaseExpiry(serverEvent.DeliveryId, extendedAt);
                    LogDeliveryLeaseExtended(_logger, _endpoint.EndpointName, serverEvent.DeliveryId, extendedAt);
                    break;

                case ConsumeServerEventKind.Delivery when serverEvent.Delivery is { } delivery:
                    if (deliveryTracker.IsRequestsClosing || abortExecutionToken.IsCancellationRequested)
                    {
                        continue;
                    }

                    _ = _resiliencePipeline.KillSwitch?.TryClaimProbeDelivery(delivery.DeliveryId);
                    DispatchTrackedDelivery(activeStream, deliveryTracker, batchCoordinator, delivery, stopAcceptingToken, streamAbortToken);
                    break;
            }
        }
    }

    private void DispatchTrackedDelivery(
        IBrokerConsumeStream activeStream,
        StreamDeliveryTracker deliveryTracker,
        StreamBatchCoordinator? batchCoordinator,
        ReceivedClientDelivery delivery,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _inFlightTasks[delivery.DeliveryId] = completion.Task;
        deliveryTracker.TrackInFlight(delivery.DeliveryId, completion.Task);

        if (batchCoordinator is not null)
        {
            _ = _deliveryCoordinator.ExecuteBatchCandidateAsync(
                _endpoint,
                activeStream,
                deliveryTracker,
                batchCoordinator,
                delivery,
                () =>
                {
                    _inFlightTasks.TryRemove(delivery.DeliveryId, out _);
                    deliveryTracker.CompleteInFlight(delivery.DeliveryId);
                    completion.TrySetResult();
                },
                stopAcceptingToken,
                streamAbortToken);
            return;
        }

        _ = ExecuteDeliveryTrackedAsync(
            activeStream,
            deliveryTracker,
            delivery,
            completion,
            stopAcceptingToken,
            streamAbortToken);
    }

    private async Task ExecuteDeliveryTrackedAsync(
        IBrokerConsumeStream stream,
        StreamDeliveryTracker deliveryTracker,
        ReceivedClientDelivery delivery,
        TaskCompletionSource completion,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        try
        {
            await _deliveryCoordinator
                .ExecuteDeliveryAsync(_endpoint, stream, deliveryTracker, delivery, stopAcceptingToken, streamAbortToken)
                .ConfigureAwait(false);
        }
        finally
        {
            _inFlightTasks.TryRemove(delivery.DeliveryId, out _);
            deliveryTracker.CompleteInFlight(delivery.DeliveryId);
            completion.TrySetResult();
        }
    }

    private static bool IsStreamActiveState(EndpointStreamState state) =>
        state is EndpointStreamState.Connected or EndpointStreamState.Paused;

    private void ApplyKillSwitchState()
    {
        KillSwitchCoordinator? killSwitch = _resiliencePipeline.KillSwitch;
        if (killSwitch is null)
        {
            return;
        }

        lock (_killSwitchApplyGate)
        {
            KillSwitchState latestState = killSwitch.State;
            (EndpointStreamState nextState, string? killSwitchLabel) = latestState switch
            {
                KillSwitchState.Open => (EndpointStreamState.Paused, "Open"),
                KillSwitchState.HalfOpen => (EndpointStreamState.Paused, "HalfOpen"),
                _ => (EndpointStreamState.Connected, null),
            };

            _ = _stateTracker.TryTransitionActiveStateWithKillSwitch(
                _endpoint.EndpointName,
                nextState,
                killSwitchLabel);
        }
    }

    private void TransitionState(EndpointStreamState next)
    {
        EndpointStreamState previous = _stateTracker.TransitionState(_endpoint.EndpointName, next);
        if (IsStreamActiveState(previous) && !IsStreamActiveState(next))
        {
            ServiceBrokerMetrics.AdjustActiveGrpcStreams(_endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Client, -1);
        }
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
        EventId = 2006,
        EventName = "DeliveryLeaseExtended",
        Level = LogLevel.Debug,
        Message = "Extended delivery lease for '{DeliveryId}' on endpoint '{EndpointName}' until {NewLeaseExpiresAt:O}.")]
    private static partial void LogDeliveryLeaseExtended(ILogger logger, string endpointName, string deliveryId, DateTimeOffset newLeaseExpiresAt);

    [LoggerMessage(
        EventId = 4001,
        EventName = "TransientOutageDetected",
        Level = LogLevel.Warning,
        Message = "gRPC ConsumeStream for endpoint '{EndpointName}' encountered a transport outage.")]
    private static partial void LogStreamError(ILogger logger, string endpointName, Exception exception);

    [LoggerMessage(
        EventId = 4002,
        EventName = "ConnectivityRecovered",
        Level = LogLevel.Information,
        Message = "gRPC ConsumeStream for endpoint '{EndpointName}' recovered connectivity cleanly.")]
    private static partial void LogConnectivityRecovered(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = 4003,
        Level = LogLevel.Warning,
        Message = "gRPC ConsumeStream for endpoint '{EndpointName}' was closed by ServiceBroker.Net.Service; scheduling reconnect.")]
    private static partial void LogStreamClosedByServer(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = 4004,
        Level = LogLevel.Warning,
        Message = "Reconnecting gRPC ConsumeStream for endpoint '{EndpointName}' (attempt {Attempt}) in {DelayMs} ms.")]
    private static partial void LogReconnectAttempt(ILogger logger, string endpointName, int attempt, long delayMs);

    [LoggerMessage(
        EventId = 4005,
        EventName = "ServerDrainingReceived",
        Level = LogLevel.Warning,
        Message = "Server signalled draining on endpoint '{EndpointName}' ({Reason}); pausing credit replenishment.")]
    private static partial void LogServerDrainingReceived(ILogger logger, string endpointName, string reason);

    [LoggerMessage(
        EventId = 4006,
        EventName = "StreamAuthenticationFailed",
        Level = LogLevel.Error,
        Message = "gRPC ConsumeStream authentication failed for endpoint '{EndpointName}': {Reason}")]
    private static partial void LogAuthenticationFailed(ILogger logger, string endpointName, string reason);

    [LoggerMessage(
        EventId = 4007,
        EventName = "StreamAuthorizationDenied",
        Level = LogLevel.Error,
        Message = "gRPC ConsumeStream authorization denied for endpoint '{EndpointName}'; backing off to max reconnect delay: {Reason}")]
    private static partial void LogAuthorizationDenied(ILogger logger, string endpointName, string reason);

    [LoggerMessage(
        EventId = ClientLogEventIds.TemporaryEndpointValidationRejected,
        EventName = "TemporaryEndpointValidationRejected",
        Level = LogLevel.Error,
        Message = "Temporary endpoint '{EndpointName}' registration was rejected by ServiceBroker.Net.Service; failing startup fast: {Reason}")]
    private static partial void LogTemporaryEndpointValidationRejected(ILogger logger, string endpointName, string reason);
}
