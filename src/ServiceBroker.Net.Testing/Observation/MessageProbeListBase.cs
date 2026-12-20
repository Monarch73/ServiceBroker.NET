namespace ServiceBroker.Net.Testing.Observation;

internal abstract class MessageProbeListBase<TItem> : IMessageProbeList<TItem>
{
    private static readonly Func<TItem, bool> MatchAll = static _ => true;

    private readonly Lock _gate = new();
    private readonly List<TItem> _items = [];
    private readonly List<TaskCompletionSource> _waiters = [];
    private readonly TestHarnessOptions _options;
    private int _version;

    protected MessageProbeListBase(TestHarnessOptions options)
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
                return _items.Count;
            }
        }
    }

    public IReadOnlyList<TItem> Snapshot()
    {
        lock (_gate)
        {
            return _items.Count == 0 ? [] : [.. _items];
        }
    }

    public async Task<bool> AnyAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default) =>
        (await WaitForFirstMatchAsync(predicate, cancellationToken).ConfigureAwait(false)).Found;

    public Task<bool> AnyAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default)
        where TMessage : class =>
        AnyAsync(CreateTypedPredicate(predicate), cancellationToken);

    public async Task<TItem?> FirstOrDefaultAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default)
    {
        (bool found, TItem? item) = await WaitForFirstMatchAsync(predicate, cancellationToken).ConfigureAwait(false);
        return found ? item : default;
    }

    public async Task<IReadOnlyList<TItem>> SelectAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default)
    {
        Func<TItem, bool> effectivePredicate = predicate ?? MatchAll;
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
            IReadOnlyList<TItem> snapshot = Snapshot();
            List<TItem> matches = FilterItems(snapshot, effectivePredicate);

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

    public Task<IReadOnlyList<TItem>> SelectAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default)
        where TMessage : class =>
        SelectAsync(CreateTypedPredicate(predicate), cancellationToken);

    public void Clear()
    {
        TaskCompletionSource[] toWake;
        lock (_gate)
        {
            _items.Clear();
            _version++;
            toWake = DrainWaitersLocked();
        }

        WakeWaiters(toWake);
    }

    internal int CountMatching(Func<TItem, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);

        lock (_gate)
        {
            int count = 0;
            for (int i = 0; i < _items.Count; i++)
            {
                if (predicate(_items[i]))
                {
                    count++;
                }
            }

            return count;
        }
    }

    internal void Add(TItem item)
    {
        TaskCompletionSource[] toWake;
        lock (_gate)
        {
            _items.Add(item);
            _version++;
            toWake = DrainWaitersLocked();
        }

        WakeWaiters(toWake);
    }

    internal void RemoveWhere(Func<TItem, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);

        TaskCompletionSource[] toWake;
        bool removedAny = false;
        lock (_gate)
        {
            for (int i = _items.Count - 1; i >= 0; i--)
            {
                if (predicate(_items[i]))
                {
                    _items.RemoveAt(i);
                    removedAny = true;
                }
            }

            if (!removedAny)
            {
                return;
            }

            _version++;
            toWake = DrainWaitersLocked();
        }

        WakeWaiters(toWake);
    }

    protected abstract object? ExtractMessage(TItem item);

    private async Task<(bool Found, TItem? Item)> WaitForFirstMatchAsync(Func<TItem, bool>? predicate, CancellationToken cancellationToken)
    {
        Func<TItem, bool> effectivePredicate = predicate ?? MatchAll;
        cancellationToken.ThrowIfCancellationRequested();

        long startTimestamp = TimeProvider.System.GetTimestamp();
        TimeSpan testTimeout = _options.TestTimeout;

        while (true)
        {
            int versionBefore = GetVersion();
            IReadOnlyList<TItem> snapshot = Snapshot();
            for (int i = 0; i < snapshot.Count; i++)
            {
                if (effectivePredicate(snapshot[i]))
                {
                    return (true, snapshot[i]);
                }
            }

            TimeSpan remaining = testTimeout - TimeProvider.System.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                return (false, default);
            }

            bool signaled = await WaitForChangeAsync(versionBefore, remaining, cancellationToken).ConfigureAwait(false);
            if (!signaled)
            {
                return (false, default);
            }
        }
    }

    private Func<TItem, bool> CreateTypedPredicate<TMessage>(Func<TMessage, bool>? predicate)
        where TMessage : class =>
        item => ExtractMessage(item) is TMessage typed && (predicate is null || predicate(typed));

    private int GetVersion()
    {
        lock (_gate)
        {
            return _version;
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

    private static List<TItem> FilterItems(IReadOnlyList<TItem> snapshot, Func<TItem, bool> predicate)
    {
        var matches = new List<TItem>();
        for (int i = 0; i < snapshot.Count; i++)
        {
            if (predicate(snapshot[i]))
            {
                matches.Add(snapshot[i]);
            }
        }

        return matches;
    }

    private async Task<bool> WaitForChangeAsync(int versionBefore, TimeSpan timeout, CancellationToken cancellationToken)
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
}
