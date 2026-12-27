namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Transport result returned when a recurring CRON schedule is manually triggered immediately.
/// </summary>
internal sealed record RecurringScheduleTransportTriggerResult(
    bool Found,
    Guid? MessageId,
    DateTimeOffset? TriggeredAtUtc);
