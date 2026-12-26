using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// <see cref="TimeProvider"/>-native per-endpoint kill switch coordinator controlling gRPC credit flow
/// (<c>Closed -&gt; Open -&gt; HalfOpen -&gt; Closed</c>) with straggler isolation.
/// </summary>
internal sealed partial class KillSwitchCoordinator : IDisposable
{
    private readonly string _endpointName;
    private readonly string _metricEndpointName;
    private readonly KillSwitchPolicyDefinition _policy;
    private readonly TimeProvider _timeProvider;
    private readonly long _originTimestamp;
    private readonly ILogger<KillSwitchCoordinator> _logger;
    private readonly Lock _gate = new();
    private readonly Queue<WindowEntry> _window = new();
    private readonly LinkedList<TaskCompletionSource> _reconnectWaiters = new();
    private readonly ITimer _restartTimer;

    private KillSwitchState _state = KillSwitchState.Closed;
    private long _stateVersion;
    private long _lastNotifiedVersion = -1;
    private int _windowTotal;
    private int _windowFailures;
    private int _heldCredits;
    private bool _probePendingDispatch;
    private string? _activeProbeDeliveryId;
    private Func<int, CancellationToken, Task>? _grantCreditsCallback;
    private Action<KillSwitchState>? _onStateChangedCallback;
    private CancellationTokenSource? _streamCts;
    private bool _disposed;

    public KillSwitchCoordinator(
        string endpointName,
        KillSwitchPolicyDefinition policy,
        TimeProvider timeProvider,
        ILogger<KillSwitchCoordinator> logger,
        string? metricEndpointName = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        if (!policy.IsEnabled)
        {
            throw new ArgumentException("Kill switch policy must be enabled.", nameof(policy));
        }

        _endpointName = endpointName;
        _metricEndpointName = string.IsNullOrWhiteSpace(metricEndpointName) ? endpointName : metricEndpointName;
        _policy = policy;
        _timeProvider = timeProvider;
        _originTimestamp = timeProvider.GetTimestamp();
        _logger = logger;
        _restartTimer = _timeProvider.CreateTimer(
            static state => ((KillSwitchCoordinator)state!).OnRestartTimerElapsed(),
            this,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan);
    }

    public string EndpointName => _endpointName;

    public KillSwitchState State
    {
        get
        {
            lock (_gate)
            {
                return _state;
            }
        }
    }

    public int HeldCredits
    {
        get
        {
            lock (_gate)
            {
                return _heldCredits;
            }
        }
    }

    internal long StateVersion
    {
        get
        {
            lock (_gate)
            {
                return _stateVersion;
            }
        }
    }

    internal int ReconnectWaiterCount
    {
        get
        {
            lock (_gate)
            {
                return _reconnectWaiters.Count;
            }
        }
    }

    /// <summary>
    /// Evaluates whether <paramref name="exception"/> counts as a tracked failure under this kill switch policy.
    /// </summary>
    public bool ShouldTrackFailure(Exception exception) => _policy.ShouldTrackFailure(exception);

    /// <summary>
    /// Attaches the active gRPC consume stream probe-credit and state-change callbacks.
    /// </summary>
    /// <param name="grantCredits">Callback that grants additional flow-control credits on the active stream.</param>
    /// <param name="onStateChanged">Callback notified when the kill switch state transitions.</param>
    /// <param name="dispatchProbeCredit">
    /// <see langword="true"/> to immediately grant one probe credit when attaching while
    /// <see cref="KillSwitchState.HalfOpen"/> with a pending probe (for drained streams with zero credits);
    /// <see langword="false"/> when the newly opened stream already carries initial credits.
    /// </param>
    public void AttachStreamProbeCallback(
        Func<int, CancellationToken, Task> grantCredits,
        Action<KillSwitchState> onStateChanged,
        bool dispatchProbeCredit = true)
    {
        ArgumentNullException.ThrowIfNull(grantCredits);
        ArgumentNullException.ThrowIfNull(onStateChanged);

        CancellationTokenSource? previousStreamCts;
        bool dispatchImmediateProbe;
        CancellationToken streamToken;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            previousStreamCts = _streamCts;
            _streamCts = new CancellationTokenSource();
            streamToken = _streamCts.Token;
            _grantCreditsCallback = grantCredits;
            _onStateChangedCallback = onStateChanged;

            dispatchImmediateProbe = dispatchProbeCredit
                && _state == KillSwitchState.HalfOpen
                && _probePendingDispatch
                && _activeProbeDeliveryId is null;
        }

        previousStreamCts?.Cancel();
        previousStreamCts?.Dispose();

        if (dispatchImmediateProbe)
        {
            _ = GrantProbeCreditSafeAsync(grantCredits, streamToken);
        }
    }

    /// <summary>
    /// Detaches the active consume stream callbacks and resets per-stream held credit accounting.
    /// </summary>
    public void DetachStream()
    {
        CancellationTokenSource? streamCtsToDispose;

        lock (_gate)
        {
            _grantCreditsCallback = null;
            _onStateChangedCallback = null;
            _heldCredits = 0;
            _activeProbeDeliveryId = null;
            if (_state == KillSwitchState.HalfOpen)
            {
                _probePendingDispatch = true;
            }

            streamCtsToDispose = _streamCts;
            _streamCts = null;
        }

        streamCtsToDispose?.Cancel();
        streamCtsToDispose?.Dispose();
    }

    /// <summary>
    /// Attempts to designate <paramref name="deliveryId"/> as the active half-open probe delivery.
    /// </summary>
    public bool TryClaimProbeDelivery(string deliveryId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        lock (_gate)
        {
            if (_state == KillSwitchState.HalfOpen && _probePendingDispatch)
            {
                _probePendingDispatch = false;
                _activeProbeDeliveryId = deliveryId;
                return true;
            }

            return false;
        }
    }

    /// <summary>
    /// Records the final delivery outcome and returns the number of stream credits to grant back to the broker.
    /// </summary>
    public int RecordOutcomeAndGetCreditsToGrant(string deliveryId, ResilienceOutcome outcome)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        return RecordOutcomeCore([deliveryId], outcome);
    }

    /// <summary>
    /// Records one logical batch outcome across <paramref name="deliveryIds"/> while holding or restoring
    /// all <c>deliveryIds.Count</c> stream credits accurately.
    /// </summary>
    public int RecordBatchOutcomeAndGetCreditsToGrant(IReadOnlyList<string> deliveryIds, ResilienceOutcome outcome)
    {
        ArgumentNullException.ThrowIfNull(deliveryIds);
        if (deliveryIds.Count == 0)
        {
            return 0;
        }

        return RecordOutcomeCore(deliveryIds, outcome);
    }

    private int RecordOutcomeCore(IReadOnlyList<string> deliveryIds, ResilienceOutcome outcome)
    {
        int creditCount = deliveryIds.Count;
        int creditsToGrant;
        TransitionKind transition = TransitionKind.None;
        KillSwitchState targetState = KillSwitchState.Closed;
        long stateVersion = 0;
        Action<KillSwitchState>? onStateChanged = null;
        List<TaskCompletionSource>? reconnectWaiters = null;
        double failureRatio = 0.0;
        int windowTotal = 0;

        lock (_gate)
        {
            if (_disposed)
            {
                return 0;
            }

            TimeSpan now = GetMonotonicNow();

            switch (_state)
            {
                case KillSwitchState.Closed:
                    if (outcome == ResilienceOutcome.Ignored)
                    {
                        return creditCount;
                    }

                    PruneWindowLocked(now);
                    bool isFailure = outcome == ResilienceOutcome.TrackedFailure;
                    _window.Enqueue(new WindowEntry(now, isFailure));
                    _windowTotal++;
                    if (isFailure)
                    {
                        _windowFailures++;
                    }

                    double ratio = (double)_windowFailures / _windowTotal;
                    if (_windowTotal >= _policy.ActivationThreshold && ratio >= _policy.TripThreshold)
                    {
                        _state = KillSwitchState.Open;
                        stateVersion = ++_stateVersion;
                        targetState = KillSwitchState.Open;
                        failureRatio = ratio;
                        windowTotal = _windowTotal;
                        ClearWindowLocked();
                        _heldCredits += creditCount;
                        _probePendingDispatch = false;
                        _activeProbeDeliveryId = null;
                        ArmRestartTimerLocked();
                        onStateChanged = _onStateChangedCallback;
                        transition = TransitionKind.Tripped;
                        creditsToGrant = 0;
                    }
                    else
                    {
                        return creditCount;
                    }

                    break;

                case KillSwitchState.Open:
                    _heldCredits += creditCount;
                    return 0;

                case KillSwitchState.HalfOpen:
                    if (!ContainsActiveProbeDeliveryLocked(deliveryIds))
                    {
                        // Late straggler(s) from before the kill switch tripped; do not resolve the active probe.
                        _heldCredits += creditCount;
                        return 0;
                    }

                    _activeProbeDeliveryId = null;

                    switch (outcome)
                    {
                        case ResilienceOutcome.Success:
                            _state = KillSwitchState.Closed;
                            stateVersion = ++_stateVersion;
                            targetState = KillSwitchState.Closed;
                            creditsToGrant = creditCount + _heldCredits;
                            _heldCredits = 0;
                            _probePendingDispatch = false;
                            ClearWindowLocked();
                            DisarmRestartTimerLocked();
                            reconnectWaiters = DrainReconnectWaitersLocked();
                            onStateChanged = _onStateChangedCallback;
                            transition = TransitionKind.Closed;
                            break;

                        case ResilienceOutcome.TrackedFailure:
                            _state = KillSwitchState.Open;
                            stateVersion = ++_stateVersion;
                            targetState = KillSwitchState.Open;
                            _heldCredits += creditCount;
                            _probePendingDispatch = false;
                            ArmRestartTimerLocked();
                            onStateChanged = _onStateChangedCallback;
                            transition = TransitionKind.ProbeFailed;
                            creditsToGrant = 0;
                            break;

                        case ResilienceOutcome.Ignored:
                            _probePendingDispatch = true;
                            return creditCount;

                        default:
                            return 0;
                    }

                    break;

                default:
                    return 0;
            }
        }

        switch (transition)
        {
            case TransitionKind.Tripped:
                LogKillSwitchTripped(
                    _logger,
                    _endpointName,
                    failureRatio * 100.0,
                    windowTotal,
                    _policy.RestartTimeout.TotalSeconds);
                ServiceBrokerMetrics.RecordKillSwitchStateTransition(
                    _metricEndpointName,
                    ServiceBrokerDiagnostics.ResilienceStates.Open);
                break;

            case TransitionKind.Closed:
                LogKillSwitchClosed(_logger, _endpointName, creditsToGrant);
                ServiceBrokerMetrics.RecordKillSwitchStateTransition(
                    _metricEndpointName,
                    ServiceBrokerDiagnostics.ResilienceStates.Closed);
                break;

            case TransitionKind.ProbeFailed:
                LogKillSwitchProbeFailed(
                    _logger,
                    _endpointName,
                    "probe delivery failed",
                    _policy.RestartTimeout.TotalSeconds);
                ServiceBrokerMetrics.RecordKillSwitchStateTransition(
                    _metricEndpointName,
                    ServiceBrokerDiagnostics.ResilienceStates.Open);
                break;
        }

        CompleteReconnectWaiters(reconnectWaiters);
        NotifyStateChanged(onStateChanged, stateVersion, targetState);
        return creditsToGrant;
    }

    private bool ContainsActiveProbeDeliveryLocked(IReadOnlyList<string> deliveryIds)
    {
        if (_activeProbeDeliveryId is null)
        {
            return false;
        }

        for (int i = 0; i < deliveryIds.Count; i++)
        {
            if (string.Equals(deliveryIds[i], _activeProbeDeliveryId, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Waits asynchronously until the kill switch is no longer <see cref="KillSwitchState.Open"/>
    /// (or until canceled or disposed).
    /// </summary>
    public Task WaitUntilReconnectAllowedAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled(cancellationToken);
        }

        LinkedListNode<TaskCompletionSource> node;

        lock (_gate)
        {
            if (_disposed || _state != KillSwitchState.Open)
            {
                return Task.CompletedTask;
            }

            node = _reconnectWaiters.AddLast(new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        }

        return AwaitReconnectWaiterAsync(node, cancellationToken);
    }

    public void Dispose()
    {
        ITimer timerToDispose;
        CancellationTokenSource? streamCtsToDispose;
        List<TaskCompletionSource> reconnectWaiters;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            Volatile.Write(ref _disposed, true);
            _grantCreditsCallback = null;
            _onStateChangedCallback = null;
            _heldCredits = 0;
            _probePendingDispatch = false;
            _activeProbeDeliveryId = null;
            timerToDispose = _restartTimer;
            streamCtsToDispose = _streamCts;
            _streamCts = null;
            reconnectWaiters = DrainReconnectWaitersLocked();
        }

        streamCtsToDispose?.Cancel();
        streamCtsToDispose?.Dispose();
        timerToDispose.Dispose();
        CancelReconnectWaiters(reconnectWaiters);
    }

    private async Task AwaitReconnectWaiterAsync(
        LinkedListNode<TaskCompletionSource> node,
        CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration registration = cancellationToken.CanBeCanceled
            ? cancellationToken.Register(
                static state =>
                {
                    var (owner, targetNode, token) = ((KillSwitchCoordinator, LinkedListNode<TaskCompletionSource>, CancellationToken))state!;
                    owner.CancelReconnectWaiter(targetNode, token);
                },
                (this, node, cancellationToken))
            : default;

        await node.Value.Task.ConfigureAwait(false);
    }

    private void CancelReconnectWaiter(LinkedListNode<TaskCompletionSource> node, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            node.List?.Remove(node);
        }

        node.Value.TrySetCanceled(cancellationToken);
    }

    private void OnRestartTimerElapsed()
    {
        Func<int, CancellationToken, Task>? grantCredits;
        Action<KillSwitchState>? onStateChanged;
        long stateVersion;
        CancellationToken streamToken;
        List<TaskCompletionSource> reconnectWaiters;

        lock (_gate)
        {
            if (_disposed || _state != KillSwitchState.Open)
            {
                return;
            }

            _state = KillSwitchState.HalfOpen;
            stateVersion = ++_stateVersion;
            if (_heldCredits > 0)
            {
                _heldCredits--;
            }

            _probePendingDispatch = true;
            _activeProbeDeliveryId = null;
            grantCredits = _grantCreditsCallback;
            onStateChanged = _onStateChangedCallback;
            streamToken = _streamCts?.Token ?? CancellationToken.None;
            reconnectWaiters = DrainReconnectWaitersLocked();
        }

        LogKillSwitchProbing(_logger, _endpointName);
        ServiceBrokerMetrics.RecordKillSwitchStateTransition(
            _metricEndpointName,
            ServiceBrokerDiagnostics.ResilienceStates.HalfOpen);
        CompleteReconnectWaiters(reconnectWaiters);
        NotifyStateChanged(onStateChanged, stateVersion, KillSwitchState.HalfOpen);

        if (grantCredits is not null)
        {
            _ = GrantProbeCreditSafeAsync(grantCredits, streamToken);
        }
    }

    internal void NotifyStateChanged(Action<KillSwitchState>? onStateChanged, long version, KillSwitchState state)
    {
        if (onStateChanged is null)
        {
            return;
        }

        lock (_gate)
        {
            if (version <= _lastNotifiedVersion || version < _stateVersion)
            {
                return;
            }

            _lastNotifiedVersion = version;
        }

        onStateChanged(state);
    }

    private async Task GrantProbeCreditSafeAsync(
        Func<int, CancellationToken, Task> grantCredits,
        CancellationToken cancellationToken)
    {
        try
        {
            await grantCredits(1, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested || Volatile.Read(ref _disposed))
        {
            // Expected on stream detach or coordinator disposal.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogKillSwitchProbeFailed(
                _logger,
                _endpointName,
                "failed to dispatch probe credit",
                _policy.RestartTimeout.TotalSeconds,
                ex);
        }
    }

    private void ArmRestartTimerLocked() =>
        _restartTimer.Change(_policy.RestartTimeout, Timeout.InfiniteTimeSpan);

    private void DisarmRestartTimerLocked() =>
        _restartTimer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);

    private void PruneWindowLocked(TimeSpan now)
    {
        TimeSpan trackingPeriod = _policy.TrackingPeriod;
        while (_window.TryPeek(out WindowEntry oldest) && now - oldest.Timestamp >= trackingPeriod)
        {
            _ = _window.Dequeue();
            _windowTotal--;
            if (oldest.IsFailure)
            {
                _windowFailures--;
            }
        }
    }

    private void ClearWindowLocked()
    {
        _window.Clear();
        _windowTotal = 0;
        _windowFailures = 0;
    }

    private List<TaskCompletionSource> DrainReconnectWaitersLocked()
    {
        if (_reconnectWaiters.Count == 0)
        {
            return [];
        }

        var drained = new List<TaskCompletionSource>(_reconnectWaiters.Count);
        foreach (TaskCompletionSource waiter in _reconnectWaiters)
        {
            drained.Add(waiter);
        }

        _reconnectWaiters.Clear();
        return drained;
    }

    private TimeSpan GetMonotonicNow() =>
        _timeProvider.GetElapsedTime(_originTimestamp, _timeProvider.GetTimestamp());

    private static void CompleteReconnectWaiters(List<TaskCompletionSource>? waiters)
    {
        if (waiters is null || waiters.Count == 0)
        {
            return;
        }

        for (int i = 0; i < waiters.Count; i++)
        {
            waiters[i].TrySetResult();
        }
    }

    private static void CancelReconnectWaiters(List<TaskCompletionSource> waiters)
    {
        for (int i = 0; i < waiters.Count; i++)
        {
            waiters[i].TrySetCanceled();
        }
    }

    [LoggerMessage(
        EventId = ClientLogEventIds.KillSwitchTripped,
        Level = LogLevel.Warning,
        Message = "Kill switch tripped for endpoint '{EndpointName}' (failure rate {FailureRatePercent:F1}% across {TotalCount} outcomes). Pausing credit flow for {RestartSeconds:F1}s.")]
    private static partial void LogKillSwitchTripped(
        ILogger logger,
        string endpointName,
        double failureRatePercent,
        int totalCount,
        double restartSeconds);

    [LoggerMessage(
        EventId = ClientLogEventIds.KillSwitchProbing,
        Level = LogLevel.Information,
        Message = "Kill switch transitioned to half-open for endpoint '{EndpointName}'. Dispatching single probe credit.")]
    private static partial void LogKillSwitchProbing(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = ClientLogEventIds.KillSwitchClosed,
        Level = LogLevel.Information,
        Message = "Kill switch closed for endpoint '{EndpointName}' after successful probe. Restoring {RestoredCredits} credit(s).")]
    private static partial void LogKillSwitchClosed(ILogger logger, string endpointName, int restoredCredits);

    [LoggerMessage(
        EventId = ClientLogEventIds.KillSwitchProbeFailed,
        Level = LogLevel.Warning,
        Message = "Kill switch probe failed for endpoint '{EndpointName}' ({Reason}). Restart timeout {RestartSeconds:F1}s.")]
    private static partial void LogKillSwitchProbeFailed(
        ILogger logger,
        string endpointName,
        string reason,
        double restartSeconds,
        Exception? exception = null);

    private enum TransitionKind
    {
        None = 0,
        Tripped = 1,
        Closed = 2,
        ProbeFailed = 3,
    }

    private readonly record struct WindowEntry(TimeSpan Timestamp, bool IsFailure);
}
