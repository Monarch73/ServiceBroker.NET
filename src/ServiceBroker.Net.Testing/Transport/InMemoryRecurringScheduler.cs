using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing.Transport;

/// <summary>
/// Virtual-time in-memory recurring CRON schedule engine driven strictly by <see cref="TimeProvider.CreateTimer"/>.
/// Mirrors <c>RecurringScheduleService</c> semantics for pause preservation, <c>TriggerNow</c>, DST evaluation,
/// misfire grace period handling, fresh UUIDv7 message generation, and timer lifecycle safety outside <c>_gate</c>.
/// </summary>
internal sealed class InMemoryRecurringScheduler : IAsyncDisposable
{
    private static readonly TimeSpan MaxTimerDelay = TimeSpan.FromDays(45);

    private readonly TimeProvider _timeProvider;
    private readonly IMessageSerializer _serializer;
    private readonly TimeSpan _misfireGracePeriod;
    private readonly Action<OutgoingTransportMessage, ScheduledTransportOperationKind> _dispatchCallback;
    private readonly Lock _gate = new();
    private readonly Dictionary<string, RecurringEntry> _schedules = new(StringComparer.OrdinalIgnoreCase);
    private bool _disposed;

    public InMemoryRecurringScheduler(
        TimeProvider timeProvider,
        IMessageSerializer serializer,
        TimeSpan misfireGracePeriod,
        Action<OutgoingTransportMessage, ScheduledTransportOperationKind> dispatchCallback)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(misfireGracePeriod, TimeSpan.Zero, nameof(misfireGracePeriod));
        ArgumentNullException.ThrowIfNull(dispatchCallback);

        _timeProvider = timeProvider;
        _serializer = serializer;
        _misfireGracePeriod = misfireGracePeriod;
        _dispatchCallback = dispatchCallback;
    }

    public int ActiveCount
    {
        get
        {
            lock (_gate)
            {
                int count = 0;
                foreach (RecurringEntry entry in _schedules.Values)
                {
                    if (!entry.IsPaused)
                    {
                        count++;
                    }
                }

                return count;
            }
        }
    }

    public RecurringScheduleTransportHandle Upsert(RecurringScheduleTransportRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        string scheduleKey = RecurringScheduleKeyValidator.Validate(request.ScheduleKey);
        CronExpression cron = ParseCron(request.CronExpression);
        string timeZoneId = string.IsNullOrWhiteSpace(request.TimeZoneId)
            ? RecurringScheduleOptions.DefaultTimeZoneId
            : request.TimeZoneId.Trim();
        TimeZoneInfo timeZone = CronExpression.ResolveTimeZone(timeZoneId);

        if (!Enum.IsDefined(request.MisfirePolicy))
        {
            throw new ServiceBrokerConfigurationException($"Unsupported RecurringMisfirePolicy value '{request.MisfirePolicy}'.");
        }

        if (request.TimeToLiveMs is < 0)
        {
            throw new ServiceBrokerConfigurationException("Recurring schedule TimeToLiveMs must be non-negative.");
        }

        MessageEnvelope template = _serializer.DeserializeEnvelope(request.Message.EnvelopeJsonUtf8);

        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        ITimer? replacedTimer = null;
        ITimer? newTimer = null;
        DateTimeOffset? nextFireUtc = null;
        bool isPaused;
        long generation;

        // Pre-allocate timer outside _gate so FakeTimeProvider never runs callbacks while holding _gate.
        ITimer candidateTimer = CreateUnarmedTimer(scheduleKey, out TimerCallbackState timerState);

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_schedules.TryGetValue(scheduleKey, out RecurringEntry? existing))
            {
                isPaused = existing.IsPaused;
                replacedTimer = existing.Timer;
                generation = existing.Generation + 1;
            }
            else
            {
                isPaused = false;
                generation = 1;
            }

            if (!isPaused)
            {
                nextFireUtc = cron.GetNextOccurrence(nowUtc, timeZone);
                if (nextFireUtc.HasValue)
                {
                    timerState.Generation = generation;
                    newTimer = candidateTimer;
                }
            }

            _schedules[scheduleKey] = new RecurringEntry
            {
                ScheduleKey = scheduleKey,
                Cron = cron,
                TimeZone = timeZone,
                MisfirePolicy = request.MisfirePolicy,
                OperationKind = request.OperationKind,
                EndpointName = request.Message.EndpointName,
                PartitionKey = request.Message.PartitionKey,
                MessageTypes = request.Message.MessageTypes,
                TemplateEnvelope = template,
                TimeToLiveMs = request.TimeToLiveMs is > 0 ? request.TimeToLiveMs : null,
                IsPaused = isPaused,
                NextFireTimeUtc = nextFireUtc,
                Generation = generation,
                Timer = newTimer,
            };
        }

        replacedTimer?.Dispose();

        if (newTimer is not null && nextFireUtc is { } dueUtc)
        {
            newTimer.Change(ComputeClampedDelay(dueUtc, nowUtc), Timeout.InfiniteTimeSpan);
        }
        else
        {
            candidateTimer.Dispose();
        }

        return new RecurringScheduleTransportHandle(scheduleKey, nextFireUtc, isPaused);
    }

    public RecurringScheduleTransportActionResult Pause(string scheduleKey)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        ITimer? timerToDispose = null;
        RecurringScheduleTransportActionResult result;

        lock (_gate)
        {
            if (_disposed || !_schedules.TryGetValue(validKey, out RecurringEntry? entry))
            {
                return new RecurringScheduleTransportActionResult(Found: false, IsPaused: false, NextFireTimeUtc: null, Changed: false);
            }

            if (entry.IsPaused)
            {
                return new RecurringScheduleTransportActionResult(Found: true, IsPaused: true, NextFireTimeUtc: null, Changed: false);
            }

            timerToDispose = entry.Timer;
            entry.Timer = null;
            entry.IsPaused = true;
            entry.NextFireTimeUtc = null;
            entry.Generation++;
            result = new RecurringScheduleTransportActionResult(Found: true, IsPaused: true, NextFireTimeUtc: null, Changed: true);
        }

        timerToDispose?.Dispose();
        return result;
    }

    public RecurringScheduleTransportActionResult Resume(string scheduleKey)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        ITimer candidateTimer = CreateUnarmedTimer(validKey, out TimerCallbackState timerState);
        ITimer? newTimer = null;
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        DateTimeOffset? nextFireUtc = null;
        RecurringScheduleTransportActionResult result;

        lock (_gate)
        {
            if (_disposed || !_schedules.TryGetValue(validKey, out RecurringEntry? entry))
            {
                result = new RecurringScheduleTransportActionResult(Found: false, IsPaused: false, NextFireTimeUtc: null, Changed: false);
            }
            else if (!entry.IsPaused)
            {
                result = new RecurringScheduleTransportActionResult(Found: true, IsPaused: false, entry.NextFireTimeUtc, Changed: false);
            }
            else
            {
                nextFireUtc = entry.Cron.GetNextOccurrence(nowUtc, entry.TimeZone);
                entry.IsPaused = false;
                entry.NextFireTimeUtc = nextFireUtc;
                entry.Generation++;
                if (nextFireUtc.HasValue)
                {
                    timerState.Generation = entry.Generation;
                    newTimer = candidateTimer;
                }

                entry.Timer = newTimer;
                result = new RecurringScheduleTransportActionResult(Found: true, IsPaused: false, nextFireUtc, Changed: true);
            }
        }

        if (newTimer is not null && nextFireUtc is { } dueUtc)
        {
            newTimer.Change(ComputeClampedDelay(dueUtc, nowUtc), Timeout.InfiniteTimeSpan);
        }
        else
        {
            candidateTimer.Dispose();
        }

        return result;
    }

    public RecurringScheduleTransportTriggerResult TriggerNow(string scheduleKey)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        RecurringEntrySnapshot snapshot;

        lock (_gate)
        {
            if (_disposed || !_schedules.TryGetValue(validKey, out RecurringEntry? entry))
            {
                return new RecurringScheduleTransportTriggerResult(Found: false, MessageId: null, TriggeredAtUtc: null);
            }

            snapshot = CaptureSnapshot(entry);
        }

        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        (Guid messageId, OutgoingTransportMessage message) = BuildFiredMessage(snapshot, nowUtc);
        _dispatchCallback(message, snapshot.OperationKind);
        return new RecurringScheduleTransportTriggerResult(Found: true, messageId, nowUtc);
    }

    public bool Delete(string scheduleKey)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        ITimer? timerToDispose;

        lock (_gate)
        {
            if (_disposed || !_schedules.Remove(validKey, out RecurringEntry? entry))
            {
                return false;
            }

            entry.Generation++;
            timerToDispose = entry.Timer;
            entry.Timer = null;
        }

        timerToDispose?.Dispose();
        return true;
    }

    public ValueTask DisposeAsync()
    {
        List<ITimer> timersToDispose = [];
        lock (_gate)
        {
            if (_disposed)
            {
                return ValueTask.CompletedTask;
            }

            _disposed = true;
            foreach (RecurringEntry entry in _schedules.Values)
            {
                entry.Generation++;
                if (entry.Timer is not null)
                {
                    timersToDispose.Add(entry.Timer);
                    entry.Timer = null;
                }
            }

            _schedules.Clear();
        }

        foreach (ITimer timer in timersToDispose)
        {
            timer.Dispose();
        }

        return ValueTask.CompletedTask;
    }

    private void OnTimerFired(string scheduleKey, long firedGeneration)
    {
        ITimer? oldTimer;
        RecurringEntrySnapshot snapshot;
        bool shouldDispatch;
        DateTimeOffset nowUtc;
        DateTimeOffset? nextFireUtc;
        long nextGeneration;

        lock (_gate)
        {
            if (_disposed
                || !_schedules.TryGetValue(scheduleKey, out RecurringEntry? entry)
                || entry.IsPaused
                || entry.Generation != firedGeneration)
            {
                return;
            }

            oldTimer = entry.Timer;
            entry.Timer = null;
            nextGeneration = entry.Generation + 1;
            entry.Generation = nextGeneration;

            nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
            snapshot = CaptureSnapshot(entry);

            // Handle early wakeup caused by MaxTimerDelay clamping without firing prematurely.
            if (entry.NextFireTimeUtc is { } expectedUtc && nowUtc < expectedUtc)
            {
                shouldDispatch = false;
                nextFireUtc = expectedUtc;
            }
            else
            {
                bool isMisfire = entry.NextFireTimeUtc is { } due && (nowUtc - due) > _misfireGracePeriod;
                DateTimeOffset referenceAfter = entry.NextFireTimeUtc is { } dueRef && dueRef > nowUtc
                    ? dueRef
                    : nowUtc;
                nextFireUtc = entry.Cron.GetNextOccurrence(referenceAfter, entry.TimeZone);
                entry.NextFireTimeUtc = nextFireUtc;
                shouldDispatch = !(isMisfire && entry.MisfirePolicy == RecurringMisfirePolicy.SkipMissed);
            }
        }

        oldTimer?.Dispose();

        if (shouldDispatch)
        {
            (_, OutgoingTransportMessage message) = BuildFiredMessage(snapshot, nowUtc);
            _dispatchCallback(message, snapshot.OperationKind);
        }

        if (nextFireUtc is not { } nextDue)
        {
            return;
        }

        ITimer candidateTimer = CreateUnarmedTimer(scheduleKey, out TimerCallbackState timerState);
        timerState.Generation = nextGeneration;
        bool armNewTimer = false;

        lock (_gate)
        {
            if (!_disposed
                && _schedules.TryGetValue(scheduleKey, out RecurringEntry? current)
                && !current.IsPaused
                && current.Generation == nextGeneration)
            {
                current.Timer = candidateTimer;
                armNewTimer = true;
            }
        }

        if (armNewTimer)
        {
            candidateTimer.Change(
                ComputeClampedDelay(nextDue, _timeProvider.GetUtcNow().ToUniversalTime()),
                Timeout.InfiniteTimeSpan);
        }
        else
        {
            candidateTimer.Dispose();
        }
    }

    private (Guid MessageId, OutgoingTransportMessage Message) BuildFiredMessage(
        RecurringEntrySnapshot snapshot,
        DateTimeOffset fireTimeUtc)
    {
        Guid newMessageId = Guid.CreateVersion7();
        DateTimeOffset? expiresAt = snapshot.TimeToLiveMs is { } ttlMs
            ? fireTimeUtc.AddMilliseconds(ttlMs)
            : null;

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (snapshot.TemplateEnvelope.Headers is not null)
        {
            foreach (KeyValuePair<string, string> entry in snapshot.TemplateEnvelope.Headers)
            {
                headers[entry.Key] = entry.Value;
            }
        }

        headers.Remove(ServiceBrokerHeaders.TraceParent);
        headers.Remove(ServiceBrokerHeaders.TraceState);
        headers[ServiceBrokerHeaders.RecurringScheduleKey] = snapshot.ScheduleKey;
        headers[ServiceBrokerHeaders.RecurringFireTimeUtc] = fireTimeUtc.ToString("O");
        headers[ServiceBrokerHeaders.MessageKind] = snapshot.OperationKind == ScheduledTransportOperationKind.Send
            ? ServiceBrokerHeaders.MessageKinds.Command
            : ServiceBrokerHeaders.MessageKinds.Event;

        if (!string.IsNullOrWhiteSpace(snapshot.PartitionKey))
        {
            headers[ServiceBrokerHeaders.PartitionKey] = snapshot.PartitionKey;
        }
        else
        {
            headers.Remove(ServiceBrokerHeaders.PartitionKey);
        }

        MessageEnvelope envelope = snapshot.TemplateEnvelope with
        {
            MessageId = newMessageId,
            CorrelationId = newMessageId,
            CausationId = null,
            ConversationId = null,
            SentAt = fireTimeUtc,
            ExpiresAt = expiresAt,
            Headers = headers,
        };

        ReadOnlyMemory<byte> bytes = _serializer.SerializeEnvelope(envelope);
        return (
            newMessageId,
            new OutgoingTransportMessage(
                snapshot.EndpointName,
                snapshot.PartitionKey,
                snapshot.MessageTypes,
                bytes,
                SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, envelope)));
    }

    private ITimer CreateUnarmedTimer(string scheduleKey, out TimerCallbackState state)
    {
        var callbackState = new TimerCallbackState(this, scheduleKey);
        state = callbackState;
        return _timeProvider.CreateTimer(
            static rawState =>
            {
                var st = (TimerCallbackState)rawState!;
                st.Scheduler.OnTimerFired(st.ScheduleKey, st.Generation);
            },
            callbackState,
            Timeout.InfiniteTimeSpan,
            Timeout.InfiniteTimeSpan);
    }

    private static RecurringEntrySnapshot CaptureSnapshot(RecurringEntry entry) =>
        new(
            entry.ScheduleKey,
            entry.OperationKind,
            entry.EndpointName,
            entry.PartitionKey,
            entry.MessageTypes,
            entry.TemplateEnvelope,
            entry.TimeToLiveMs);

    private static TimeSpan ComputeClampedDelay(DateTimeOffset dueUtc, DateTimeOffset nowUtc)
    {
        TimeSpan delay = dueUtc - nowUtc;
        if (delay <= TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }

        return delay > MaxTimerDelay ? MaxTimerDelay : delay;
    }

    private static CronExpression ParseCron(string? cronExpression)
    {
        if (string.IsNullOrWhiteSpace(cronExpression))
        {
            throw new ServiceBrokerConfigurationException("CRON expression cannot be null, empty, or whitespace.");
        }

        try
        {
            return CronExpression.Parse(cronExpression);
        }
        catch (FormatException ex)
        {
            throw new ServiceBrokerConfigurationException($"Invalid CRON expression '{cronExpression}': {ex.Message}", ex);
        }
    }

    private sealed class TimerCallbackState(InMemoryRecurringScheduler scheduler, string scheduleKey)
    {
        public InMemoryRecurringScheduler Scheduler { get; } = scheduler;
        public string ScheduleKey { get; } = scheduleKey;
        public long Generation { get; set; }
    }

    private sealed record RecurringEntrySnapshot(
        string ScheduleKey,
        ScheduledTransportOperationKind OperationKind,
        string EndpointName,
        string? PartitionKey,
        IReadOnlyList<string> MessageTypes,
        MessageEnvelope TemplateEnvelope,
        long? TimeToLiveMs);

    private sealed class RecurringEntry
    {
        public required string ScheduleKey { get; init; }
        public required CronExpression Cron { get; init; }
        public required TimeZoneInfo TimeZone { get; init; }
        public required RecurringMisfirePolicy MisfirePolicy { get; init; }
        public required ScheduledTransportOperationKind OperationKind { get; init; }
        public required string EndpointName { get; init; }
        public required string? PartitionKey { get; init; }
        public required IReadOnlyList<string> MessageTypes { get; init; }
        public required MessageEnvelope TemplateEnvelope { get; init; }
        public required long? TimeToLiveMs { get; init; }
        public bool IsPaused { get; set; }
        public DateTimeOffset? NextFireTimeUtc { get; set; }
        public long Generation { get; set; }
        public ITimer? Timer { get; set; }
    }
}
