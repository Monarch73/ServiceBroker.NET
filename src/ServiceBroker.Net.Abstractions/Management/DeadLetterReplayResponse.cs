namespace ServiceBroker.Net.Management;

/// <summary>
/// Result returned by <c>POST /api/v1/endpoints/{name}/dlq/replay</c>.
/// </summary>
public sealed record DeadLetterReplayResponse(
    string EndpointName,
    int ReplayedCount,
    int SkippedUnparseableCount,
    IReadOnlyList<Guid> ReplayedMessageIds,
    int ScannedCount = 0,
    int SkippedCount = 0,
    string? TargetEndpoint = null,
    int SkippedMissingTargetCount = 0,
    IReadOnlyList<string>? MissingTargetEndpoints = null);
