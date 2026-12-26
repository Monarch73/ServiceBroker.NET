using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.Testing.Observation;

internal sealed class SagaProbeList<TState> : ISagaProbeList<TState>
    where TState : class, ISagaState
{
    private static readonly Func<TState, bool> MatchAll = static _ => true;

    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, TState> _itemsById = [];
    private readonly List<Guid> _order = [];
    private readonly List<TaskCompletionSource> _waiters = [];
    private readonly TestHarnessOptions _options;
    private int _version;

    public SagaProbeList(TestHarnessOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _itemsById.Count;
            }
        }
    }

    public IReadOnlyList<TState> Snapshot()
    {
        lock (_gate)
        {
            if (_order.Count == 0)
            {
                return [];
            }

            var result = new List<TState>(_order.Count);
            for (int i = 0; i < _order.Count; i++)
            {
                result.Add(_itemsById[_order[i]]);
            }

            return result;
        }
    }

    public bool Contains(Guid correlationId)
    {
        lock (_gate)
        {
            return _itemsById.ContainsKey(correlationId);
        }
    }

    public Task<bool> AnyAsync(Guid correlationId, CancellationToken cancellationToken = default) =>
        AnyAsync(instance => instance.CorrelationId == correlationId, cancellationToken);

    public async Task<bool> AnyAsync(Func<TState, bool>? predicate = null, CancellationToken cancellationToken = default)
    {
        Func<TState, bool> effectivePredicate = predicate ?? MatchAll;
        cancellationToken.ThrowIfCancellationRequested();

        long startTimestamp = TimeProvider.System.GetTimestamp();
        TimeSpan testTimeout = _options.TestTimeout;

        while (true)
        {
            int versionBefore = GetVersion();
            if (HasMatch(effectivePredicate))
            {
                return true;
            }

            TimeSpan remaining = testTimeout - TimeProvider.System.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                return false;
            }

            bool signaled = await WaitForChangeAsync(versionBefore, remaining, cancellationToken).ConfigureAwait(false);
            if (!signaled)
            {
                return false;
            }
        }
    }

    public async Task<IReadOnlyList<TState>> SelectAsync(Func<TState, bool>? predicate = null, CancellationToken cancellationToken = default)
    {
        Func<TState, bool> effectivePredicate = predicate ?? MatchAll;
        cancellationToken.ThrowIfCancellationRequested();

        long overallStart = TimeProvider.System.GetTimestamp();
        TimeSpan testTimeout = _options.TestTimeout;
        TimeSpan inactivityTimeout = _options.TestInactivityTimeout;

        bool hasMatched = false;
        int lastMatchCount = 0;
        long lastActivityTimestamp = 0;

        while (true)
        {
            int versionBefore = GetVersion();
            IReadOnlyList<TState> snapshot = Snapshot();
            List<TState> matches = FilterItems(snapshot, effectivePredicate);

            if (matches.Count > 0)
            {
                if (!hasMatched || matches.Count != lastMatchCount)
                {
                    hasMatched = true;
                    lastMatchCount = matches.Count;
                    lastActivityTimestamp = TimeProvider.System.GetTimestamp();
                }

                TimeSpan inactivityRemaining = inactivityTimeout - TimeProvider.System.GetElapsedTime(lastActivityTimestamp);
                if (inactivityRemaining <= TimeSpan.Zero)
                {
                    return matches;
                }

                bool signaled = await WaitForChangeAsync(versionBefore, inactivityRemaining, cancellationToken).ConfigureAwait(false);
                if (!signaled)
                {
                    return FilterItems(Snapshot(), effectivePredicate);
                }

                continue;
            }

            hasMatched = false;
            lastMatchCount = 0;

            TimeSpan remaining = testTimeout - TimeProvider.System.GetElapsedTime(overallStart);
            if (remaining <= TimeSpan.Zero)
            {
                return [];
            }

            bool firstSignaled = await WaitForChangeAsync(versionBefore, remaining, cancellationToken).ConfigureAwait(false);
            if (!firstSignaled)
            {
                return [];
            }
        }
    }

    internal int GetVersion()
    {
        lock (_gate)
        {
            return _version;
        }
    }

    internal bool TryGet(Guid correlationId, out TState? instance)
    {
        lock (_gate)
        {
            return _itemsById.TryGetValue(correlationId, out instance);
        }
    }

    internal void Upsert(TState instance)
    {
        ArgumentNullException.ThrowIfNull(instance);

        TaskCompletionSource[] toWake;
        lock (_gate)
        {
            if (!_itemsById.ContainsKey(instance.CorrelationId))
            {
                _order.Add(instance.CorrelationId);
            }

            _itemsById[instance.CorrelationId] = instance;
            _version++;
            toWake = DrainWaitersLocked();
        }

        WakeWaiters(toWake);
    }

    internal void AddIfAbsent(TState instance)
    {
        ArgumentNullException.ThrowIfNull(instance);

        TaskCompletionSource[] toWake;
        lock (_gate)
        {
            if (!_itemsById.TryAdd(instance.CorrelationId, instance))
            {
                return;
            }

            _order.Add(instance.CorrelationId);
            _version++;
            toWake = DrainWaitersLocked();
        }

        WakeWaiters(toWake);
    }

    internal void Remove(Guid correlationId)
    {
        TaskCompletionSource[] toWake;
        lock (_gate)
        {
            if (_itemsById.Remove(correlationId))
            {
                _order.Remove(correlationId);
            }

            _version++;
            toWake = DrainWaitersLocked();
        }

        WakeWaiters(toWake);
    }

    internal async Task<bool> WaitForChangeAsync(int versionBefore, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_gate)
        {
            if (_version != versionBefore)
            {
                return true;
            }

            _waiters.Add(waiter);
        }

        try
        {
            // Probe wait timeouts MUST use wall-clock TimeProvider.System so frozen virtual clocks never deadlock.
            var timeoutTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            await using CancellationTokenRegistration ctRegistration = cancellationToken.Register(
                static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false),
                timeoutTcs);

            using ITimer timer = TimeProvider.System.CreateTimer(
                static state => ((TaskCompletionSource<bool>)state!).TrySetResult(true),
                timeoutTcs,
                timeout,
                Timeout.InfiniteTimeSpan);

            Task completed = await Task.WhenAny(waiter.Task, timeoutTcs.Task).ConfigureAwait(false);
            if (ReferenceEquals(completed, waiter.Task))
            {
                return true;
            }

            cancellationToken.ThrowIfCancellationRequested();
            return false;
        }
        finally
        {
            lock (_gate)
            {
                _waiters.Remove(waiter);
            }
        }
    }

    private bool HasMatch(Func<TState, bool> predicate)
    {
        lock (_gate)
        {
            for (int i = 0; i < _order.Count; i++)
            {
                if (predicate(_itemsById[_order[i]]))
                {
                    return true;
                }
            }

            return false;
        }
    }

    private TaskCompletionSource[] DrainWaitersLocked()
    {
        if (_waiters.Count == 0)
        {
            return [];
        }

        TaskCompletionSource[] copy = [.. _waiters];
        _waiters.Clear();
        return copy;
    }

    private static void WakeWaiters(TaskCompletionSource[] waiters)
    {
        for (int i = 0; i < waiters.Length; i++)
        {
            waiters[i].TrySetResult();
        }
    }

    private static List<TState> FilterItems(IReadOnlyList<TState> snapshot, Func<TState, bool> predicate)
    {
        var matches = new List<TState>();
        for (int i = 0; i < snapshot.Count; i++)
        {
            if (predicate(snapshot[i]))
            {
                matches.Add(snapshot[i]);
            }
        }

        return matches;
    }
}
