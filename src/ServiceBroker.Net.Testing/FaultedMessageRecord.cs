using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Captures a faulted consumer attempt observed by the in-memory test harness.
/// </summary>
/// <param name="DeliveryId">The unique broker delivery identifier.</param>
/// <param name="EndpointName">The receiving endpoint name.</param>
/// <param name="MessageId">The unique message identifier from the envelope, if parseable.</param>
/// <param name="MessageType">The primary logical message type URN from the envelope, if parseable.</param>
/// <param name="MessageTypes">The ordered list of logical message type URNs satisfied by the message.</param>
/// <param name="Message">The deserialized payload instance when available, otherwise <see langword="null"/>.</param>
/// <param name="Envelope">The parsed wire envelope when available, otherwise <see langword="null"/>.</param>
/// <param name="ConsumerTypes">The consumer CLR types bound to the dispatched message contract on the endpoint.</param>
/// <param name="Exception">The exception thrown by the consumer or consume pipeline.</param>
/// <param name="RetryAttempt">The zero-based Tier 1 immediate retry attempt index.</param>
/// <param name="RedeliveryAttempt">The zero-based Tier 2 delayed redelivery attempt index.</param>
/// <param name="Timestamp">The timestamp recorded by the harness <see cref="TimeProvider"/>.</param>
public sealed record FaultedMessageRecord(
    string DeliveryId,
    string EndpointName,
    Guid? MessageId,
    string? MessageType,
    IReadOnlyList<string> MessageTypes,
    object? Message,
    MessageEnvelope? Envelope,
    IReadOnlyList<Type> ConsumerTypes,
    Exception Exception,
    int RetryAttempt,
    int RedeliveryAttempt,
    DateTimeOffset Timestamp);
