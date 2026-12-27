namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Result returned by recurring CRON schedule pause or resume operations.
/// </summary>
/// <param name="ScheduleKey">Unique URL-safe logical schedule identifier.</param>
/// <param name="Found"><see langword="true"/> if the schedule existed; otherwise <see langword="false"/>.</param>
/// <param name="IsPaused">Resulting pause state after the operation.</param>
/// <param name="NextFireTimeUtc">Resulting next scheduled UTC firing timestamp, or <see langword="null"/> when paused or exhausted.</param>
/// <param name="Changed"><see langword="true"/> if the pause state changed; <see langword="false"/> if already in the requested state or missing.</param>
public sealed record RecurringScheduleActionOutcome(
    string ScheduleKey,
    bool Found,
    bool IsPaused,
    DateTimeOffset? NextFireTimeUtc,
    bool Changed);
