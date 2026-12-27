namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Result returned when a recurring CRON schedule is created or updated.
/// </summary>
/// <param name="ScheduleKey">Unique URL-safe logical schedule identifier.</param>
/// <param name="NextFireTimeUtc">Next scheduled UTC firing timestamp, or <see langword="null"/> when paused or exhausted.</param>
/// <param name="IsPaused">Whether the schedule is currently paused.</param>
public sealed record RecurringScheduleUpsertOutcome(
    string ScheduleKey,
    DateTimeOffset? NextFireTimeUtc,
    bool IsPaused);
