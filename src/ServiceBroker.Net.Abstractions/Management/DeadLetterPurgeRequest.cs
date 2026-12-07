namespace ServiceBroker.Net.Management;

/// <summary>
/// Request payload for <c>DELETE /api/v1/endpoints/{name}/dlq</c>.
/// </summary>
public sealed record DeadLetterPurgeRequest(
    bool Confirm = false,
    int MaxCount = 100);
