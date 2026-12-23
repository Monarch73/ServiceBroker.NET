namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Immutable provider-agnostic snapshot of a consumer inbox deduplication record.
/// </summary>
/// <param name="Id">Storage-assigned primary key.</param>
/// <param name="MessageId">Unique incoming message identifier.</param>
/// <param name="EndpointName">Receive endpoint name scoped to the deduplication entry.</param>
/// <param name="ReceivedAtUtc">UTC timestamp when the message was first received.</param>
/// <param name="ProcessedAtUtc">UTC timestamp when consumer execution committed, or <see langword="null"/> if still in progress.</param>
/// <param name="LockId">Optional lock identifier held during processing.</param>
/// <param name="ConcurrencyToken">Optimistic concurrency token updated on state transitions.</param>
public sealed record InboxStateRecord(
    long Id,
    Guid MessageId,
    string EndpointName,
    DateTimeOffset ReceivedAtUtc,
    DateTimeOffset? ProcessedAtUtc,
    Guid? LockId,
    Guid ConcurrencyToken);
