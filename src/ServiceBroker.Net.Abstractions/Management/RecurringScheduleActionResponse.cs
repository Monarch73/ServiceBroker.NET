namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>POST /api/v1/recurring/{key}/pause</c> and <c>POST /api/v1/recurring/{key}/resume</c>.
/// </summary>
/// <param name="ScheduleKey">Unique logical identifier of the affected recurring schedule.</param>
/// <param name="IsPaused">Resulting paused state of the recurring schedule.</param>
/// <param name="NextFireTimeUtc">Next computed UTC fire timestamp, or <see langword="null"/> when paused or exhausted.</param>
/// <param name="Changed"><see langword="true"/> if the operation transitioned the schedule's paused state; otherwise <see langword="false"/>.</param>
public sealed record RecurringScheduleActionResponse(
    string ScheduleKey,
    bool IsPaused,
    DateTimeOffset? NextFireTimeUtc,
    bool Changed);
