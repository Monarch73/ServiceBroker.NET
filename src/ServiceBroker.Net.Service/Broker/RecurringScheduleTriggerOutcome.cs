namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Result returned when a recurring CRON schedule is manually triggered immediately.
/// </summary>
/// <param name="ScheduleKey">Unique URL-safe logical schedule identifier.</param>
/// <param name="Found"><see langword="true"/> if the schedule existed; otherwise <see langword="false"/>.</param>
/// <param name="MessageId">Generated UUIDv7 message identifier of the dispatched instance, or <see langword="null"/> if not found.</param>
/// <param name="TriggeredAtUtc">UTC timestamp when the manual trigger was dispatched, or <see langword="null"/> if not found.</param>
public sealed record RecurringScheduleTriggerOutcome(
    string ScheduleKey,
    bool Found,
    Guid? MessageId,
    DateTimeOffset? TriggeredAtUtc);
