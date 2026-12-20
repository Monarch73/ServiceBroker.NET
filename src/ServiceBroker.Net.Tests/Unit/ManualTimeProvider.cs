namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Minimal thread-safe manual <see cref="TimeProvider"/> for deterministic virtual-time unit tests
/// without taking an external testing package dependency.
/// </summary>
internal sealed class ManualTimeProvider : TimeProvider
{
    private static readonly DateTimeOffset DefaultStartUtc = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private readonly Lock _gate = new();
    private readonly List<ManualTimer> _timers = [];
    private DateTimeOffset _utcNow;

    public ManualTimeProvider(DateTimeOffset? startUtc = null) =>
        _utcNow = (startUtc ?? DefaultStartUtc).ToUniversalTime();

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    public override DateTimeOffset GetUtcNow()
    {
        lock (_gate)
        {
            return _utcNow;
        }
    }

    public override long GetTimestamp()
    {
        lock (_gate)
        {
            return _utcNow.UtcTicks;
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        ArgumentNullException.ThrowIfNull(callback);

        var timer = new ManualTimer(this, callback, state);
        timer.Change(dueTime, period);
        return timer;
    }

    public void Advance(TimeSpan delta)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(delta, TimeSpan.Zero);

        DateTimeOffset target;
        lock (_gate)
        {
            target = _utcNow.Add(delta);
        }

        while (true)
        {
            ManualTimer? nextTimer = null;
            TimerCallback? callback = null;
            object? state = null;

            lock (_gate)
            {
                DateTimeOffset earliestDue = DateTimeOffset.MaxValue;
                for (int i = 0; i < _timers.Count; i++)
                {
                    ManualTimer candidate = _timers[i];
                    if (candidate.Disposed || candidate.DueAtUtc is not { } dueAt || dueAt > target)
                    {
                        continue;
                    }

                    if (dueAt < earliestDue)
                    {
                        earliestDue = dueAt;
                        nextTimer = candidate;
                    }
                }

                if (nextTimer is null)
                {
                    _utcNow = target;
                    break;
                }

                _utcNow = earliestDue;
                callback = nextTimer.Callback;
                state = nextTimer.State;

                if (nextTimer.Period != Timeout.InfiniteTimeSpan && nextTimer.Period > TimeSpan.Zero)
                {
                    nextTimer.DueAtUtc = earliestDue.Add(nextTimer.Period);
                }
                else
                {
                    nextTimer.DueAtUtc = null;
                }
            }

            callback(state);
        }
    }

    private void RegisterTimer(ManualTimer timer)
    {
        lock (_gate)
        {
            if (!_timers.Contains(timer))
            {
                _timers.Add(timer);
            }
        }
    }

    private void DisposeTimer(ManualTimer timer)
    {
        lock (_gate)
        {
            if (timer.Disposed)
            {
                return;
            }

            timer.Disposed = true;
            timer.DueAtUtc = null;
            _timers.Remove(timer);
        }
    }

    private bool UpdateTimerSchedule(ManualTimer timer, TimeSpan dueTime, TimeSpan period)
    {
        TimerCallback? immediateCallback = null;
        object? immediateState = null;

        lock (_gate)
        {
            if (timer.Disposed)
            {
                return false;
            }

            timer.Period = period;
            if (dueTime == Timeout.InfiniteTimeSpan)
            {
                timer.DueAtUtc = null;
                return true;
            }

            TimeSpan normalizedDue = dueTime < TimeSpan.Zero ? TimeSpan.Zero : dueTime;
            if (normalizedDue == TimeSpan.Zero)
            {
                timer.DueAtUtc = period != Timeout.InfiniteTimeSpan && period > TimeSpan.Zero
                    ? _utcNow.Add(period)
                    : null;
                immediateCallback = timer.Callback;
                immediateState = timer.State;
            }
            else
            {
                timer.DueAtUtc = _utcNow.Add(normalizedDue);
            }
        }

        immediateCallback?.Invoke(immediateState);
        return true;
    }

    private sealed class ManualTimer : ITimer
    {
        private readonly ManualTimeProvider _owner;

        public ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state)
        {
            _owner = owner;
            Callback = callback;
            State = state;
            _owner.RegisterTimer(this);
        }

        public TimerCallback Callback { get; }

        public object? State { get; }

        public DateTimeOffset? DueAtUtc { get; set; }

        public TimeSpan Period { get; set; } = Timeout.InfiniteTimeSpan;

        public bool Disposed { get; set; }

        public bool Change(TimeSpan dueTime, TimeSpan period) =>
            _owner.UpdateTimerSchedule(this, dueTime, period);

        public void Dispose() => _owner.DisposeTimer(this);

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
