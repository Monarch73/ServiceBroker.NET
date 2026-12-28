namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Tracks consecutive transient dispatch failures per <c>DialogTimer</c> conversation handle
/// and computes bounded, monotonically growing timer re-arm delays in whole seconds.
/// </summary>
internal sealed class TimerDispatchRetryTracker
{
    private const int MaxTrackedHandles = 4096;
    private const int MaxBackoffExponent = 16;
    private const double JitterFloorFactor = 0.75;
    private static readonly TimeSpan StaleEntryLifetime = TimeSpan.FromHours(1);

    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, RetryEntry> _attempts = [];

    /// <summary>Gets the number of currently tracked conversation handles.</summary>
    internal int TrackedCount
    {
        get
        {
            lock (_gate)
            {
                return _attempts.Count;
            }
        }
    }

    /// <summary>
    /// Computes a bounded whole-second retry delay for a zero-based consecutive failure index.
    /// </summary>
    internal static int ComputeRetryDelaySeconds(
        int failureIndex,
        TimeSpan minDelay,
        TimeSpan maxDelay,
        bool isDeadlock,
        double? randomSample = null)
    {
        int minSeconds = Math.Max(1, (int)Math.Ceiling(minDelay.TotalSeconds));
        int maxSeconds = Math.Max(minSeconds, (int)Math.Ceiling(maxDelay.TotalSeconds));

        if (isDeadlock)
        {
            return minSeconds;
        }

        int clampedIndex = Math.Clamp(failureIndex, 0, MaxBackoffExponent);
        int ceilingSeconds = (int)Math.Min(maxSeconds, (long)minSeconds << clampedIndex);
        int floorSeconds = Math.Max(minSeconds, (int)Math.Ceiling(ceilingSeconds * JitterFloorFactor));

        if (floorSeconds >= ceilingSeconds)
        {
            return ceilingSeconds;
        }

        double sample = Math.Clamp(randomSample ?? Random.Shared.NextDouble(), 0.0, 1.0);
        int range = ceilingSeconds - floorSeconds + 1;
        return Math.Clamp(floorSeconds + (int)Math.Floor(sample * range), floorSeconds, ceilingSeconds);
    }

    /// <summary>
    /// Returns the next attempt number and re-arm delay without mutating tracker state.
    /// Call <see cref="RecordFailure"/> strictly after the outer SQL transaction commits.
    /// </summary>
    public (int AttemptNumber, int DelaySeconds) PeekNextRetry(
        Guid conversationHandle,
        TimeSpan minDelay,
        TimeSpan maxDelay,
        bool isDeadlock,
        double? randomSample = null)
    {
        int existingCount;
        lock (_gate)
        {
            existingCount = _attempts.TryGetValue(conversationHandle, out RetryEntry entry)
                ? entry.AttemptCount
                : 0;
        }

        int delaySeconds = ComputeRetryDelaySeconds(existingCount, minDelay, maxDelay, isDeadlock, randomSample);
        return (existingCount + 1, delaySeconds);
    }

    /// <summary>
    /// Records a committed transient dispatch deferral for <paramref name="conversationHandle"/>,
    /// pruning stale entries and enforcing the <see cref="MaxTrackedHandles"/> cap.
    /// </summary>
    public void RecordFailure(Guid conversationHandle, int attemptNumber, DateTimeOffset utcNow)
    {
        lock (_gate)
        {
            DateTimeOffset cutoff = utcNow - StaleEntryLifetime;
            PruneStaleEntries(cutoff);

            if (!_attempts.ContainsKey(conversationHandle) && _attempts.Count >= MaxTrackedHandles)
            {
                RemoveOldestEntry();
            }

            _attempts[conversationHandle] = new RetryEntry(attemptNumber, utcNow);
        }
    }

    /// <summary>
    /// Removes retry state for <paramref name="conversationHandle"/> after a committed terminal outcome.
    /// </summary>
    public void Clear(Guid conversationHandle)
    {
        lock (_gate)
        {
            _attempts.Remove(conversationHandle);
        }
    }

    private void PruneStaleEntries(DateTimeOffset cutoff)
    {
        if (_attempts.Count == 0)
        {
            return;
        }

        List<Guid>? expired = null;
        foreach (KeyValuePair<Guid, RetryEntry> pair in _attempts)
        {
            if (pair.Value.LastUpdatedUtc < cutoff)
            {
                expired ??= [];
                expired.Add(pair.Key);
            }
        }

        if (expired is not null)
        {
            foreach (Guid key in expired)
            {
                _attempts.Remove(key);
            }
        }
    }

    private void RemoveOldestEntry()
    {
        Guid oldestKey = default;
        DateTimeOffset oldestTimestamp = DateTimeOffset.MaxValue;
        bool found = false;

        foreach (KeyValuePair<Guid, RetryEntry> pair in _attempts)
        {
            if (!found || pair.Value.LastUpdatedUtc < oldestTimestamp)
            {
                oldestKey = pair.Key;
                oldestTimestamp = pair.Value.LastUpdatedUtc;
                found = true;
            }
        }

        if (found)
        {
            _attempts.Remove(oldestKey);
        }
    }

    private readonly record struct RetryEntry(int AttemptCount, DateTimeOffset LastUpdatedUtc);
}
