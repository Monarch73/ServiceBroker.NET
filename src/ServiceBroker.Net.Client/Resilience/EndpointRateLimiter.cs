using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Zero-dependency, <see cref="TimeProvider"/>-native per-endpoint rate limiter supporting
/// <see cref="RateLimitAlgorithm.FixedWindow"/>, <see cref="RateLimitAlgorithm.SlidingWindow"/>,
/// and <see cref="RateLimitAlgorithm.TokenBucket"/>.
/// </summary>
internal sealed partial class EndpointRateLimiter : IDisposable
{
    private readonly string _endpointName;
    private readonly string _metricEndpointName;
    private readonly RateLimitAlgorithm _algorithm;
    private readonly int _permitLimit;
    private readonly TimeSpan _window;
    private readonly int _tokensPerPeriod;
    private readonly int _segmentsPerWindow;
    private readonly TimeSpan _segmentDuration;
    private readonly int[] _segmentCounts;
    private readonly TimeProvider _timeProvider;
    private readonly long _originTimestamp;
    private readonly ILogger<EndpointRateLimiter> _logger;
    private readonly Lock _gate = new();
    private readonly LinkedList<Waiter> _permitWaiters = new();
    private readonly LinkedList<Waiter> _capacityWaiters = new();
    private readonly ITimer _timer;

    private TimeSpan _fixedWindowStart;
    private int _fixedWindowCount;

    private TimeSpan _currentSegmentStart;
    private int _currentSegmentIndex;
    private int _activeSlidingCount;

    private TimeSpan _lastReplenishTime;
    private int _availableTokens;

    private bool _disposed;

    public EndpointRateLimiter(
        string endpointName,
        RateLimitPolicyDefinition policy,
        TimeProvider timeProvider,
        ILogger<EndpointRateLimiter> logger,
        string? metricEndpointName = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        if (!policy.IsEnabled)
        {
            throw new ArgumentException("Rate limit policy must be enabled.", nameof(policy));
        }

        if (policy.PermitLimit <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), policy.PermitLimit, "PermitLimit must be positive.");
        }

        if (policy.Window <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), policy.Window, "Window must be positive.");
        }

        _endpointName = endpointName;
        _metricEndpointName = string.IsNullOrWhiteSpace(metricEndpointName) ? endpointName : metricEndpointName;
        _algorithm = policy.Algorithm;
        _permitLimit = policy.PermitLimit;
        _window = policy.Window;
        _tokensPerPeriod = policy.TokensPerPeriod;

        if (_algorithm == RateLimitAlgorithm.TokenBucket && policy.TokensPerPeriod <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(policy),
                policy.TokensPerPeriod,
                "TokensPerPeriod must be positive for TokenBucket.");
        }

        _timeProvider = timeProvider;
        _originTimestamp = timeProvider.GetTimestamp();
        _logger = logger;

        if (_algorithm == RateLimitAlgorithm.SlidingWindow)
        {
            int requestedSegments = Math.Max(1, policy.SegmentsPerWindow);
            long rawSegmentTicks = _window.Ticks / requestedSegments;
            if (rawSegmentTicks <= 0)
            {
                _segmentsPerWindow = 1;
                _segmentDuration = _window;
            }
            else
            {
                _segmentsPerWindow = requestedSegments;
                _segmentDuration = TimeSpan.FromTicks(rawSegmentTicks);
            }

            _segmentCounts = new int[_segmentsPerWindow];
        }
        else
        {
            _segmentsPerWindow = 1;
            _segmentDuration = _window;
            _segmentCounts = [];
        }

        _availableTokens = _permitLimit;
        _timer = _timeProvider.CreateTimer(
            static state => ((EndpointRateLimiter)state!).OnTimerElapsed(),
            this,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan);
    }

    public string EndpointName => _endpointName;

    /// <summary>
    /// Acquires one rate-limit permit, waiting asynchronously in FIFO order if the limit is currently exhausted.
    /// </summary>
    public ValueTask AcquireAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        LinkedListNode<Waiter> node;
        long waitStartTimestamp;

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            long rawNow = _timeProvider.GetTimestamp();
            TimeSpan now = _timeProvider.GetElapsedTime(_originTimestamp, rawNow);
            ReplenishLocked(now);

            if (_permitWaiters.Count == 0 && TryConsumePermitLocked())
            {
                return ValueTask.CompletedTask;
            }

            waitStartTimestamp = rawNow;
            node = _permitWaiters.AddLast(new Waiter());
            UpdateTimerLocked(now);
        }

        return AwaitWaiterAsync(node, waitStartTimestamp, recordMetricAndLog: true, cancellationToken);
    }

    /// <summary>
    /// Waits asynchronously without consuming a permit until at least one permit is available
    /// and no consuming waiters are queued ahead.
    /// </summary>
    public ValueTask WaitForCapacityAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        LinkedListNode<Waiter> node;
        long waitStartTimestamp;

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            long rawNow = _timeProvider.GetTimestamp();
            TimeSpan now = _timeProvider.GetElapsedTime(_originTimestamp, rawNow);
            ReplenishLocked(now);

            if (_permitWaiters.Count == 0 && HasAvailablePermitLocked())
            {
                return ValueTask.CompletedTask;
            }

            waitStartTimestamp = rawNow;
            node = _capacityWaiters.AddLast(new Waiter());
            UpdateTimerLocked(now);
        }

        return AwaitWaiterAsync(node, waitStartTimestamp, recordMetricAndLog: false, cancellationToken);
    }

    public void Dispose()
    {
        ITimer timerToDispose;
        List<Waiter> waitersToCancel;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            waitersToCancel = DrainAllWaitersLocked();
            timerToDispose = _timer;
        }

        timerToDispose.Dispose();
        CancelWaiters(waitersToCancel);
    }

    private async ValueTask AwaitWaiterAsync(
        LinkedListNode<Waiter> node,
        long waitStartTimestamp,
        bool recordMetricAndLog,
        CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration registration = cancellationToken.CanBeCanceled
            ? cancellationToken.Register(
                static state =>
                {
                    var (owner, targetNode, token) = ((EndpointRateLimiter, LinkedListNode<Waiter>, CancellationToken))state!;
                    owner.CancelWaiter(targetNode, token);
                },
                (this, node, cancellationToken))
            : default;

        await node.Value.Completion.Task.ConfigureAwait(false);

        if (recordMetricAndLog)
        {
            double waitDurationMs = _timeProvider.GetElapsedTime(waitStartTimestamp).TotalMilliseconds;
            ServiceBrokerMetrics.RecordRateLimitWait(_metricEndpointName, waitDurationMs);
            LogRateLimitWaitThrottled(_logger, _endpointName, waitDurationMs);
        }
    }

    private void CancelWaiter(LinkedListNode<Waiter> node, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (node.List is not null)
            {
                node.List.Remove(node);
                if (!_disposed)
                {
                    UpdateTimerLocked(GetMonotonicNow());
                }
            }
        }

        node.Value.Completion.TrySetCanceled(cancellationToken);
    }

    private void OnTimerElapsed()
    {
        List<Waiter>? toComplete;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            TimeSpan now = GetMonotonicNow();
            ReplenishLocked(now);
            toComplete = ProcessWaitersLocked();
            UpdateTimerLocked(now);
        }

        CompleteWaiters(toComplete);
    }

    private List<Waiter>? ProcessWaitersLocked()
    {
        List<Waiter>? toComplete = null;

        while (_permitWaiters.First is { } firstPermitNode && TryConsumePermitLocked())
        {
            _permitWaiters.RemoveFirst();
            toComplete ??= [];
            toComplete.Add(firstPermitNode.Value);
        }

        if (_permitWaiters.Count == 0 && HasAvailablePermitLocked())
        {
            while (_capacityWaiters.First is { } firstCapacityNode)
            {
                _capacityWaiters.RemoveFirst();
                toComplete ??= [];
                toComplete.Add(firstCapacityNode.Value);
            }
        }

        return toComplete;
    }

    private List<Waiter> DrainAllWaitersLocked()
    {
        var drained = new List<Waiter>(_permitWaiters.Count + _capacityWaiters.Count);
        foreach (Waiter waiter in _permitWaiters)
        {
            drained.Add(waiter);
        }

        foreach (Waiter waiter in _capacityWaiters)
        {
            drained.Add(waiter);
        }

        _permitWaiters.Clear();
        _capacityWaiters.Clear();
        return drained;
    }

    private void UpdateTimerLocked(TimeSpan now)
    {
        if (_permitWaiters.Count == 0 && _capacityWaiters.Count == 0)
        {
            _timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            return;
        }

        TimeSpan delay = GetDelayUntilNextPermitLocked(now);
        if (delay <= TimeSpan.Zero)
        {
            delay = TimeSpan.FromTicks(1);
        }

        _timer.Change(delay, Timeout.InfiniteTimeSpan);
    }

    private TimeSpan GetMonotonicNow() =>
        _timeProvider.GetElapsedTime(_originTimestamp, _timeProvider.GetTimestamp());

    private void ReplenishLocked(TimeSpan now)
    {
        switch (_algorithm)
        {
            case RateLimitAlgorithm.FixedWindow:
                ReplenishFixedWindowLocked(now);
                break;

            case RateLimitAlgorithm.SlidingWindow:
                ReplenishSlidingWindowLocked(now);
                break;

            case RateLimitAlgorithm.TokenBucket:
                ReplenishTokenBucketLocked(now);
                break;
        }
    }

    private void ReplenishFixedWindowLocked(TimeSpan now)
    {
        if (now - _fixedWindowStart >= _window)
        {
            _fixedWindowCount = 0;
            _fixedWindowStart = now;
        }
    }

    private void ReplenishSlidingWindowLocked(TimeSpan now)
    {
        TimeSpan elapsed = now - _currentSegmentStart;
        if (elapsed < _segmentDuration)
        {
            return;
        }

        long segmentsPassed = elapsed.Ticks / _segmentDuration.Ticks;
        if (segmentsPassed >= _segmentsPerWindow)
        {
            Array.Clear(_segmentCounts);
            _activeSlidingCount = 0;
            _currentSegmentIndex = 0;
            _currentSegmentStart = now;
            return;
        }

        int steps = (int)segmentsPassed;
        for (int i = 0; i < steps; i++)
        {
            _currentSegmentIndex = (_currentSegmentIndex + 1) % _segmentsPerWindow;
            _activeSlidingCount -= _segmentCounts[_currentSegmentIndex];
            _segmentCounts[_currentSegmentIndex] = 0;
        }

        _currentSegmentStart += TimeSpan.FromTicks(segmentsPassed * _segmentDuration.Ticks);
    }

    private void ReplenishTokenBucketLocked(TimeSpan now)
    {
        TimeSpan elapsed = now - _lastReplenishTime;
        if (elapsed < _window)
        {
            return;
        }

        long periodsPassed = elapsed.Ticks / _window.Ticks;
        if (periodsPassed <= 0)
        {
            return;
        }

        long added = periodsPassed > long.MaxValue / _tokensPerPeriod
            ? long.MaxValue
            : periodsPassed * _tokensPerPeriod;
        long updated = Math.Min(_permitLimit, _availableTokens + added);
        _availableTokens = (int)updated;

        _lastReplenishTime = _availableTokens >= _permitLimit
            ? now
            : _lastReplenishTime + TimeSpan.FromTicks(periodsPassed * _window.Ticks);
    }

    private bool HasAvailablePermitLocked() =>
        _algorithm switch
        {
            RateLimitAlgorithm.FixedWindow => _fixedWindowCount < _permitLimit,
            RateLimitAlgorithm.SlidingWindow => _activeSlidingCount < _permitLimit,
            RateLimitAlgorithm.TokenBucket => _availableTokens > 0,
            _ => false,
        };

    private bool TryConsumePermitLocked()
    {
        switch (_algorithm)
        {
            case RateLimitAlgorithm.FixedWindow:
                if (_fixedWindowCount >= _permitLimit)
                {
                    return false;
                }

                _fixedWindowCount++;
                return true;

            case RateLimitAlgorithm.SlidingWindow:
                if (_activeSlidingCount >= _permitLimit)
                {
                    return false;
                }

                _segmentCounts[_currentSegmentIndex]++;
                _activeSlidingCount++;
                return true;

            case RateLimitAlgorithm.TokenBucket:
                if (_availableTokens <= 0)
                {
                    return false;
                }

                _availableTokens--;
                return true;

            default:
                return false;
        }
    }

    private TimeSpan GetDelayUntilNextPermitLocked(TimeSpan now)
    {
        switch (_algorithm)
        {
            case RateLimitAlgorithm.FixedWindow:
                {
                    TimeSpan remaining = _window - (now - _fixedWindowStart);
                    return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
                }

            case RateLimitAlgorithm.SlidingWindow:
                {
                    for (int offset = 1; offset <= _segmentsPerWindow; offset++)
                    {
                        int slot = (_currentSegmentIndex + offset) % _segmentsPerWindow;
                        if (_segmentCounts[slot] > 0)
                        {
                            TimeSpan expireAt = _currentSegmentStart + TimeSpan.FromTicks(offset * _segmentDuration.Ticks);
                            TimeSpan remaining = expireAt - now;
                            return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
                        }
                    }

                    return _segmentDuration;
                }

            case RateLimitAlgorithm.TokenBucket:
                {
                    TimeSpan remaining = _window - (now - _lastReplenishTime);
                    return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
                }

            default:
                return _window;
        }
    }

    private static void CompleteWaiters(List<Waiter>? waiters)
    {
        if (waiters is null)
        {
            return;
        }

        for (int i = 0; i < waiters.Count; i++)
        {
            waiters[i].Completion.TrySetResult();
        }
    }

    private static void CancelWaiters(List<Waiter> waiters)
    {
        for (int i = 0; i < waiters.Count; i++)
        {
            waiters[i].Completion.TrySetCanceled();
        }
    }

    [LoggerMessage(
        EventId = ClientLogEventIds.RateLimitWaitThrottled,
        Level = LogLevel.Debug,
        Message = "Rate limiter for endpoint '{EndpointName}' delayed delivery by {WaitDurationMs:F2} ms.")]
    private static partial void LogRateLimitWaitThrottled(ILogger logger, string endpointName, double waitDurationMs);

    private sealed class Waiter
    {
        public TaskCompletionSource Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
