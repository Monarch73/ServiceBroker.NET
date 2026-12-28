namespace ServiceBroker.Net.Management;

/// <summary>
/// Paginated response returned by <c>GET /api/v1/scheduled</c>, including both pending and permanently failed rows.
/// </summary>
/// <param name="PayloadInspectionEnabled"><see langword="true"/> when payload inspection is enabled on the management API.</param>
/// <param name="Count">Number of scheduled message entries returned in <paramref name="Messages"/>.</param>
/// <param name="TotalPendingCount">Total number of pending scheduled messages currently stored in the broker.</param>
/// <param name="Messages">Failed (first) and pending scheduled messages ordered by scheduled enqueue time ascending.</param>
/// <param name="TotalFailedCount">Total number of permanently failed scheduled messages currently retained in the broker.</param>
public sealed record ScheduledMessagesResponse(
    bool PayloadInspectionEnabled,
    int Count,
    long TotalPendingCount,
    IReadOnlyList<ScheduledMessageDto> Messages,
    long TotalFailedCount = 0);
