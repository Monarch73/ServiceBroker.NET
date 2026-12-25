namespace ServiceBroker.Net.Management;

/// <summary>
/// Result returned by <c>DELETE /api/v1/endpoints/{name}/dlq</c>.
/// </summary>
public sealed record DeadLetterPurgeResponse(
    string EndpointName,
    int PurgedCount,
    int ScannedCount = 0,
    int SkippedCount = 0);
