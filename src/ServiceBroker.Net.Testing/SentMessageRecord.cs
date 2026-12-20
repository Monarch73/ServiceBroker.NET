using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Captures a point-to-point message or request submitted to the in-memory broker.
/// </summary>
/// <param name="MessageId">The unique message identifier from the envelope, if parseable.</param>
/// <param name="EndpointName">The destination endpoint name.</param>
/// <param name="MessageType">The primary logical message type URN from the envelope, if parseable.</param>
/// <param name="MessageTypes">The ordered list of logical message type URNs satisfied by the message.</param>
/// <param name="PartitionKey">The optional ordering partition key.</param>
/// <param name="Message">The deserialized payload instance when available, otherwise <see langword="null"/>.</param>
/// <param name="Envelope">The parsed wire envelope when valid JSON, otherwise <see langword="null"/>.</param>
/// <param name="Timestamp">The timestamp recorded by the harness <see cref="TimeProvider"/>.</param>
/// <param name="IsBatch"><see langword="true"/> when sent via <c>SendBatchAsync</c>; otherwise <see langword="false"/>.</param>
/// <param name="IsRequest"><see langword="true"/> when submitted as a Request/Response message; otherwise <see langword="false"/>.</param>
/// <param name="FromConsumerAck"><see langword="true"/> when committed atomically as part of a consumer <c>ACK</c>; otherwise <see langword="false"/>.</param>
public sealed record SentMessageRecord(
    Guid? MessageId,
    string EndpointName,
    string? MessageType,
    IReadOnlyList<string> MessageTypes,
    string? PartitionKey,
    object? Message,
    MessageEnvelope? Envelope,
    DateTimeOffset Timestamp,
    bool IsBatch,
    bool IsRequest,
    bool FromConsumerAck);
