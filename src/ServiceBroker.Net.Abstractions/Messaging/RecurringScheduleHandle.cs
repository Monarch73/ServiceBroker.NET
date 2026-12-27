namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Handle returned when creating or updating a recurring CRON schedule.
/// </summary>
/// <param name="ScheduleKey">Unique, URL-safe logical identifier of the recurring schedule.</param>
/// <param name="NextFireTimeUtc">Next computed UTC fire timestamp, or <see langword="null"/> when paused or no future occurrence exists.</param>
/// <param name="IsPaused"><see langword="true"/> if the recurring schedule is currently paused; otherwise <see langword="false"/>.</param>
public sealed record RecurringScheduleHandle(
    string ScheduleKey,
    DateTimeOffset? NextFireTimeUtc,
    bool IsPaused);
