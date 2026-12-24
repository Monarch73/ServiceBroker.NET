using ServiceBroker.Net.Client.Transport;

namespace ServiceBroker.Net.Testing.Transport;

/// <summary>
/// Virtual-time in-memory scheduler keyed by <see cref="Guid"/> token identifier using <see cref="TimeProvider.CreateTimer"/>.
/// Timer mutations and disposal execute outside <c>_gate</c> to avoid deadlocks with synchronous virtual-clock callbacks.
/// </summary>
internal sealed class InMemoryMessageScheduler : IAsyncDisposable
{
    private readonly record struct PendingEntry(
        ScheduledTransportMessage Item,
        bool FromConsumerAck,
        ITimer Timer,
        Action<ScheduledTransportMessage, bool> DispatchCallback);

    private readonly TimeProvider _timeProvider;
    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, PendingEntry> _pending = [];
    private bool _disposed;

    public InMemoryMessageScheduler(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
    }

    public int PendingCount
    {
        get
        {
            lock (_gate)
            {
                return _pending.Count;
            }
        }
    }

    public void Schedule(
        ScheduledTransportMessage item,
        bool fromConsumerAck,
        Action<ScheduledTransportMessage, bool> dispatchCallback)
    {
        ArgumentNullException.ThrowIfNull(item);
        ArgumentNullException.ThrowIfNull(dispatchCallback);

        TimeSpan delay = item.ScheduledEnqueueTimeUtc.ToUniversalTime() - _timeProvider.GetUtcNow();
        if (delay <= TimeSpan.Zero)
        {
            if (!IsDisposed())
            {
                dispatchCallback(item, fromConsumerAck);
            }

            return;
        }

        ITimer? timer;
        ITimer? replacedTimer = null;
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            if (_pending.Remove(item.TokenId, out PendingEntry existing))
            {
                replacedTimer = existing.Timer;
            }

            timer = _timeProvider.CreateTimer(
                static state =>
                {
                    var (scheduler, tokenId) = ((InMemoryMessageScheduler, Guid))state!;
                    scheduler.OnTimerFired(tokenId);
                },
                (this, item.TokenId),
                Timeout.InfiniteTimeSpan,
                Timeout.InfiniteTimeSpan);

            _pending[item.TokenId] = new PendingEntry(item, fromConsumerAck, timer, dispatchCallback);
        }

        replacedTimer?.Dispose();

        // Arm outside _gate so synchronous/immediate virtual-clock callbacks cannot deadlock.
        timer.Change(delay, Timeout.InfiniteTimeSpan);
    }

    public bool TryCancel(Guid tokenId)
    {
        if (tokenId == Guid.Empty)
        {
            return false;
        }

        ITimer? timerToDispose;
        lock (_gate)
        {
            if (_disposed || !_pending.Remove(tokenId, out PendingEntry entry))
            {
                return false;
            }

            timerToDispose = entry.Timer;
        }

        timerToDispose.Dispose();
        return true;
    }

    public ValueTask DisposeAsync()
    {
        List<ITimer> timersToDispose;
        lock (_gate)
        {
            if (_disposed)
            {
                return ValueTask.CompletedTask;
            }

            _disposed = true;
            timersToDispose = new List<ITimer>(_pending.Count);
            foreach (PendingEntry entry in _pending.Values)
            {
                timersToDispose.Add(entry.Timer);
            }

            _pending.Clear();
        }

        foreach (ITimer timer in timersToDispose)
        {
            timer.Dispose();
        }

        return ValueTask.CompletedTask;
    }

    private bool IsDisposed()
    {
        lock (_gate)
        {
            return _disposed;
        }
    }

    private void OnTimerFired(Guid tokenId)
    {
        PendingEntry entry;
        lock (_gate)
        {
            if (_disposed || !_pending.Remove(tokenId, out entry))
            {
                return;
            }
        }

        entry.Timer.Dispose();
        entry.DispatchCallback(entry.Item, entry.FromConsumerAck);
    }
}
