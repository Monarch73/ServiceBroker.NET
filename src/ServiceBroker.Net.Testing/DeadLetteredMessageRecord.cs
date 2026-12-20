using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Captures a delivery moved to an endpoint's in-memory dead-letter queue.
/// </summary>
/// <param name="EndpointName">The endpoint whose dead-letter queue received the message.</param>
/// <param name="Reason">The terminal dead-letter reason.</param>
/// <param name="DeadLetterEnvelope">The canonical dead-letter envelope wrapper.</param>
/// <param name="Timestamp">The timestamp when the delivery was dead-lettered.</param>
public sealed record DeadLetteredMessageRecord(
    string EndpointName,
    DeadLetterReason Reason,
    DeadLetterEnvelope DeadLetterEnvelope,
    DateTimeOffset Timestamp);
