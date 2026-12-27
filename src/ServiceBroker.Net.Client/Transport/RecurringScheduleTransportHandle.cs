namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Transport result returned when a recurring CRON schedule is created or updated.
/// </summary>
internal sealed record RecurringScheduleTransportHandle(
    string ScheduleKey,
    DateTimeOffset? NextFireTimeUtc,
    bool IsPaused);
