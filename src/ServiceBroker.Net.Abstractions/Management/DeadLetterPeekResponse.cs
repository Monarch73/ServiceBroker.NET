namespace ServiceBroker.Net.Management;

/// <summary>
/// Paginated peek response returned by <c>GET /api/v1/endpoints/{name}/dlq</c>.
/// </summary>
public sealed record DeadLetterPeekResponse(
    string EndpointName,
    bool PayloadInspectionEnabled,
    int Count,
    IReadOnlyList<DeadLetterSummaryDto> Messages,
    int ScannedCount = 0,
    bool HasMore = false);
