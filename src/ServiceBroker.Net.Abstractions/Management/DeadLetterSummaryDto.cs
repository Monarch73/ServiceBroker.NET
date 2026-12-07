using System.Text.Json;
using System.Text.Json.Serialization;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Single dead-letter entry returned by <c>GET /api/v1/endpoints/{name}/dlq</c>.
/// <see cref="Payload"/> and <see cref="RawBodyBase64"/> are strictly <see langword="null"/> unless
/// <c>ManagementOptions.EnablePayloadInspection = true</c> (<c>NFR-011</c>, <c>ADR-012</c>).
/// </summary>
public sealed record DeadLetterSummaryDto(
    Guid QueueConversationHandle,
    long QueueMessageSequenceNumber,
    Guid? MessageId,
    string? MessageType,
    Guid? CorrelationId,
    DateTimeOffset DeadLetteredAtUtc,
    [property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason Reason,
    string OriginalEndpoint,
    string ExceptionType,
    string FaultMessage,
    int RetryAttempts,
    int RedeliveryAttempts,
    string HostName,
    IReadOnlyDictionary<string, string>? Headers,
    JsonElement? Payload,
    string? RawBodyBase64,
    bool PayloadRedacted);
