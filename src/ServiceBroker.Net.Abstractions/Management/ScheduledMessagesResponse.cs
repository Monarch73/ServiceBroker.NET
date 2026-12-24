namespace ServiceBroker.Net.Management;

/// <summary>
/// Paginated response returned by <c>GET /api/v1/scheduled</c>.
/// </summary>
/// <param name="PayloadInspectionEnabled"><see langword="true"/> when payload inspection is enabled on the management API.</param>
/// <param name="Count">Number of scheduled message entries returned in <paramref name="Messages"/>.</param>
/// <param name="TotalPendingCount">Total number of pending scheduled messages currently stored in the broker.</param>
/// <param name="Messages">Pending scheduled messages ordered by scheduled enqueue time ascending.</param>
public sealed record ScheduledMessagesResponse(
    bool PayloadInspectionEnabled,
    int Count,
    long TotalPendingCount,
    IReadOnlyList<ScheduledMessageDto> Messages);
