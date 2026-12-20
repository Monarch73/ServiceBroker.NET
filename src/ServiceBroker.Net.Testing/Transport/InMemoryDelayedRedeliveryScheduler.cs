namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryDelayedRedeliveryScheduler : IAsyncDisposable
{
    private readonly TimeProvider _timeProvider;
    private readonly Lock _gate = new();
    private readonly Dictionary<long, ITimer> _timers = [];
    private long _nextId;
    private bool _disposed;

    public InMemoryDelayedRedeliveryScheduler(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
    }

    public void Schedule(TimeSpan delay, Action callback)
    {
        ArgumentNullException.ThrowIfNull(callback);

        TimeSpan effectiveDelay = delay < TimeSpan.Zero ? TimeSpan.Zero : delay;
        long timerId;
        ITimer? timer = null;
        bool runImmediately = false;

        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            timerId = ++_nextId;
            if (effectiveDelay == TimeSpan.Zero)
            {
                runImmediately = true;
            }
            else
            {
                timer = _timeProvider.CreateTimer(
                    static state =>
                    {
                        var (scheduler, id, action) = ((InMemoryDelayedRedeliveryScheduler, long, Action))state!;
                        scheduler.OnTimerFired(id, action);
                    },
                    (this, timerId, callback),
                    Timeout.InfiniteTimeSpan,
                    Timeout.InfiniteTimeSpan);
                _timers[timerId] = timer;
            }
        }

        if (runImmediately)
        {
            callback();
            return;
        }

        // Schedule outside _gate so synchronous/immediate timer callbacks cannot race against dictionary insertion or deadlock.
        timer!.Change(effectiveDelay, Timeout.InfiniteTimeSpan);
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
            timersToDispose = [.. _timers.Values];
            _timers.Clear();
        }

        foreach (ITimer timer in timersToDispose)
        {
            timer.Dispose();
        }

        return ValueTask.CompletedTask;
    }

    private void OnTimerFired(long timerId, Action callback)
    {
        ITimer? timer;
        lock (_gate)
        {
            if (_disposed || !_timers.Remove(timerId, out timer))
            {
                return;
            }
        }

        timer.Dispose();
        callback();
    }
}
