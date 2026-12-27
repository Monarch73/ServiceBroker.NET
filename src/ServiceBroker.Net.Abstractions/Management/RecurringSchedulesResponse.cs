namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>GET /api/v1/recurring</c>.
/// </summary>
/// <param name="PayloadInspectionEnabled"><see langword="true"/> when payload inspection is enabled and permitted for the caller.</param>
/// <param name="Count">Number of recurring schedule entries returned in <paramref name="Schedules"/>.</param>
/// <param name="TotalCount">Total number of recurring schedules stored in the broker.</param>
/// <param name="ActiveCount">Total number of active (unpaused) recurring schedules.</param>
/// <param name="PausedCount">Total number of paused recurring schedules.</param>
/// <param name="Schedules">Recurring schedules ordered by paused state and next fire timestamp ascending.</param>
public sealed record RecurringSchedulesResponse(
    bool PayloadInspectionEnabled,
    int Count,
    long TotalCount,
    long ActiveCount,
    long PausedCount,
    IReadOnlyList<RecurringScheduleDto> Schedules);
