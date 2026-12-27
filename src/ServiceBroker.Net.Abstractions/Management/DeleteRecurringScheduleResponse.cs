namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>DELETE /api/v1/recurring/{key}</c>.
/// </summary>
/// <param name="ScheduleKey">Unique logical identifier of the recurring schedule.</param>
/// <param name="Deleted"><see langword="true"/> if the schedule existed and was deleted; otherwise <see langword="false"/>.</param>
public sealed record DeleteRecurringScheduleResponse(
    string ScheduleKey,
    bool Deleted);
