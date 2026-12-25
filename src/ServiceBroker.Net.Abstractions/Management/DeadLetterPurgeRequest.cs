using System.Text.Json.Serialization;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Request payload for <c>DELETE /api/v1/endpoints/{name}/dlq</c>.
/// </summary>
public sealed record DeadLetterPurgeRequest(
    bool Confirm = false,
    int MaxCount = 100,
    IReadOnlyList<Guid>? MessageIds = null,
    string? MessageType = null,
    [property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason? Reason = null,
    DateTimeOffset? OlderThanUtc = null,
    DateTimeOffset? NewerThanUtc = null,
    string? OriginalEndpoint = null,
    IReadOnlyList<DeadLetterQueueEntryKey>? QueueEntryKeys = null);
