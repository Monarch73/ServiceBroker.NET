using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Captures a message scheduled for future delivery through the in-memory broker.
/// </summary>
/// <param name="TokenId">The unique cancellation token identifier assigned to the scheduled message.</param>
/// <param name="MessageId">The unique message identifier from the envelope, if parseable.</param>
/// <param name="EndpointName">The destination endpoint name for scheduled sends, or <see langword="null"/> for scheduled publishes.</param>
/// <param name="MessageType">The primary logical message type URN from the envelope, if parseable.</param>
/// <param name="MessageTypes">The ordered list of logical message type URNs satisfied by the message.</param>
/// <param name="PartitionKey">The optional ordering partition key.</param>
/// <param name="Message">The deserialized payload instance when available, otherwise <see langword="null"/>.</param>
/// <param name="Envelope">The parsed wire envelope when valid JSON, otherwise <see langword="null"/>.</param>
/// <param name="ScheduledEnqueueTimeUtc">The normalized UTC timestamp when the message is scheduled to be enqueued.</param>
/// <param name="Timestamp">The timestamp recorded by the harness <see cref="TimeProvider"/> when the schedule was accepted.</param>
/// <param name="FromConsumerAck"><see langword="true"/> when committed atomically as part of a consumer <c>ACK</c>; otherwise <see langword="false"/>.</param>
public sealed record ScheduledMessageRecord(
    Guid TokenId,
    Guid? MessageId,
    string? EndpointName,
    string? MessageType,
    IReadOnlyList<string> MessageTypes,
    string? PartitionKey,
    object? Message,
    MessageEnvelope? Envelope,
    DateTimeOffset ScheduledEnqueueTimeUtc,
    DateTimeOffset Timestamp,
    bool FromConsumerAck);
