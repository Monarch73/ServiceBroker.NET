using System.Text.Json.Serialization;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Request payload for <c>POST /api/v1/endpoints/{name}/dlq/replay</c>.
/// </summary>
public sealed record DeadLetterReplayRequest(
    int MaxCount = 50,
    IReadOnlyList<Guid>? MessageIds = null,
    string? MessageType = null,
    [property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason? Reason = null,
    DateTimeOffset? OlderThanUtc = null,
    DateTimeOffset? NewerThanUtc = null,
    string? TargetEndpoint = null,
    string? OriginalEndpoint = null);
