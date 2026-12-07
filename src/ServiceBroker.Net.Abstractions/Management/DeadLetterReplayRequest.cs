namespace ServiceBroker.Net.Management;

/// <summary>
/// Request payload for <c>POST /api/v1/endpoints/{name}/dlq/replay</c>.
/// </summary>
public sealed record DeadLetterReplayRequest(
    int MaxCount = 50,
    IReadOnlyList<Guid>? MessageIds = null);
