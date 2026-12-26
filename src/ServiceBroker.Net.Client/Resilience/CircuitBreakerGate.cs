using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// <see cref="TimeProvider"/>-native per-endpoint circuit breaker state machine
/// (<c>Closed -&gt; Open -&gt; HalfOpen -&gt; Closed</c>) with single-probe concurrency exclusion.
/// </summary>
internal sealed partial class CircuitBreakerGate
{
    private readonly string _endpointName;
    private readonly string _metricEndpointName;
    private readonly CircuitBreakerPolicyDefinition _policy;
    private readonly TimeProvider _timeProvider;
    private readonly long _originTimestamp;
    private readonly ILogger<CircuitBreakerGate> _logger;
    private readonly Lock _gate = new();
    private readonly Queue<WindowEntry> _window = new();

    private CircuitBreakerState _state = CircuitBreakerState.Closed;
    private TimeSpan _openedAt;
    private bool _probeInFlight;
    private int _windowTotal;
    private int _windowFailures;

    public CircuitBreakerGate(
        string endpointName,
        CircuitBreakerPolicyDefinition policy,
        TimeProvider timeProvider,
        ILogger<CircuitBreakerGate> logger,
        string? metricEndpointName = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        if (!policy.IsEnabled)
        {
            throw new ArgumentException("Circuit breaker policy must be enabled.", nameof(policy));
        }

        _endpointName = endpointName;
        _metricEndpointName = string.IsNullOrWhiteSpace(metricEndpointName) ? endpointName : metricEndpointName;
        _policy = policy;
        _timeProvider = timeProvider;
        _originTimestamp = timeProvider.GetTimestamp();
        _logger = logger;
    }

    public string EndpointName => _endpointName;

    public CircuitBreakerState State
    {
        get
        {
            lock (_gate)
            {
                return _state;
            }
        }
    }

    /// <summary>
    /// Performs a non-consuming peek indicating whether an invocation would immediately fast-fail right now.
    /// Does not transition <see cref="CircuitBreakerState.Open"/> to <see cref="CircuitBreakerState.HalfOpen"/>
    /// or claim the half-open probe slot.
    /// </summary>
    public bool IsCurrentlyOpen()
    {
        lock (_gate)
        {
            return _state switch
            {
                CircuitBreakerState.Closed => false,
                CircuitBreakerState.Open => GetMonotonicNow() - _openedAt < _policy.ResetInterval,
                CircuitBreakerState.HalfOpen => _probeInFlight,
                _ => false,
            };
        }
    }

    /// <summary>
    /// Executes <paramref name="action"/> guarded by the endpoint circuit breaker state machine.
    /// </summary>
    public async Task ExecuteAsync<TState>(
        TState state,
        Func<TState, CancellationToken, Task> action,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(action);

        bool isProbe = EnterOrThrow();

        try
        {
            await action(state, cancellationToken).ConfigureAwait(false);
            RecordOutcome(isProbe, ResilienceOutcome.Success);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            RecordOutcome(isProbe, ResilienceOutcome.Ignored);
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            ResilienceOutcome outcome = _policy.ShouldTrackFailure(ex)
                ? ResilienceOutcome.TrackedFailure
                : ResilienceOutcome.Ignored;
            RecordOutcome(isProbe, outcome);
            throw;
        }
    }

    private bool EnterOrThrow()
    {
        bool isProbe;
        bool transitionedToHalfOpen = false;
        TimeSpan? rejectedRetryAfter = null;

        lock (_gate)
        {
            TimeSpan now = GetMonotonicNow();

            switch (_state)
            {
                case CircuitBreakerState.Closed:
                    isProbe = false;
                    break;

                case CircuitBreakerState.Open:
                    {
                        TimeSpan elapsed = now - _openedAt;
                        if (elapsed < _policy.ResetInterval)
                        {
                            rejectedRetryAfter = _policy.ResetInterval - elapsed;
                            isProbe = false;
                            break;
                        }

                        _state = CircuitBreakerState.HalfOpen;
                        _probeInFlight = true;
                        transitionedToHalfOpen = true;
                        isProbe = true;
                        break;
                    }

                case CircuitBreakerState.HalfOpen:
                    if (_probeInFlight)
                    {
                        rejectedRetryAfter = TimeSpan.Zero;
                        isProbe = false;
                        break;
                    }

                    _probeInFlight = true;
                    isProbe = true;
                    break;

                default:
                    isProbe = false;
                    break;
            }
        }

        if (rejectedRetryAfter is { } retryAfter)
        {
            ServiceBrokerMetrics.RecordCircuitBreakerRejected(_metricEndpointName);
            throw new CircuitBreakerOpenException(_endpointName, retryAfter);
        }

        if (transitionedToHalfOpen)
        {
            LogCircuitBreakerHalfOpen(_logger, _endpointName);
            ServiceBrokerMetrics.RecordCircuitBreakerStateTransition(
                _metricEndpointName,
                ServiceBrokerDiagnostics.ResilienceStates.HalfOpen);
        }

        return isProbe;
    }

    private void RecordOutcome(bool isProbe, ResilienceOutcome outcome)
    {
        bool opened = false;
        bool closed = false;
        double failureRatio = 0.0;
        int windowTotal = 0;

        lock (_gate)
        {
            TimeSpan now = GetMonotonicNow();

            if (isProbe)
            {
                if (_state != CircuitBreakerState.HalfOpen)
                {
                    return;
                }

                _probeInFlight = false;

                switch (outcome)
                {
                    case ResilienceOutcome.Success:
                        _state = CircuitBreakerState.Closed;
                        ClearWindowLocked();
                        closed = true;
                        break;

                    case ResilienceOutcome.TrackedFailure:
                        _state = CircuitBreakerState.Open;
                        _openedAt = now;
                        ClearWindowLocked();
                        opened = true;
                        failureRatio = 1.0;
                        windowTotal = 1;
                        break;

                    case ResilienceOutcome.Ignored:
                        // Stay HalfOpen; probe slot has already been released.
                        break;
                }
            }
            else
            {
                if (_state != CircuitBreakerState.Closed || outcome == ResilienceOutcome.Ignored)
                {
                    return;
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
                if (_windowTotal >= _policy.ActiveThreshold && ratio >= _policy.TripThreshold)
                {
                    _state = CircuitBreakerState.Open;
                    _openedAt = now;
                    failureRatio = ratio;
                    windowTotal = _windowTotal;
                    ClearWindowLocked();
                    opened = true;
                }
            }
        }

        if (opened)
        {
            LogCircuitBreakerOpened(
                _logger,
                _endpointName,
                failureRatio * 100.0,
                windowTotal,
                _policy.ResetInterval.TotalSeconds);
            ServiceBrokerMetrics.RecordCircuitBreakerStateTransition(
                _metricEndpointName,
                ServiceBrokerDiagnostics.ResilienceStates.Open);
        }
        else if (closed)
        {
            LogCircuitBreakerClosed(_logger, _endpointName);
            ServiceBrokerMetrics.RecordCircuitBreakerStateTransition(
                _metricEndpointName,
                ServiceBrokerDiagnostics.ResilienceStates.Closed);
        }
    }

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

    private TimeSpan GetMonotonicNow() =>
        _timeProvider.GetElapsedTime(_originTimestamp, _timeProvider.GetTimestamp());

    [LoggerMessage(
        EventId = ClientLogEventIds.CircuitBreakerOpened,
        Level = LogLevel.Warning,
        Message = "Circuit breaker opened for endpoint '{EndpointName}' (failure rate {FailureRatePercent:F1}% across {TotalCount} outcomes). Fast-failing for {ResetSeconds:F1}s.")]
    private static partial void LogCircuitBreakerOpened(
        ILogger logger,
        string endpointName,
        double failureRatePercent,
        int totalCount,
        double resetSeconds);

    [LoggerMessage(
        EventId = ClientLogEventIds.CircuitBreakerHalfOpen,
        Level = LogLevel.Information,
        Message = "Circuit breaker transitioned to half-open for endpoint '{EndpointName}'. Allowing a single probe request.")]
    private static partial void LogCircuitBreakerHalfOpen(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = ClientLogEventIds.CircuitBreakerClosed,
        Level = LogLevel.Information,
        Message = "Circuit breaker closed for endpoint '{EndpointName}' after successful probe.")]
    private static partial void LogCircuitBreakerClosed(ILogger logger, string endpointName);

    private readonly record struct WindowEntry(TimeSpan Timestamp, bool IsFailure);
}
