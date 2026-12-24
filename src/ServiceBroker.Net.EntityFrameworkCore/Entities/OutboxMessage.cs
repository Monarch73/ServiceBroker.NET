using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Entities;

/// <summary>
/// EF Core persistence entity representing a staged outgoing message in the transactional outbox.
/// Timestamp columns use UTC <see cref="DateTime"/> values for native cross-provider LINQ translation.
/// </summary>
public sealed class OutboxMessage
{
    /// <summary>Gets or sets the monotonically increasing storage-assigned sequence number ordering delivery.</summary>
    public long SequenceNumber { get; set; }

    /// <summary>Gets or sets the unique envelope message identifier (UUIDv7).</summary>
    public Guid MessageId { get; set; }

    /// <summary>Gets or sets the optional Bus Outbox unit-of-work identifier grouping messages committed together.</summary>
    public Guid? OutboxId { get; set; }

    /// <summary>Gets or sets the optional source incoming message identifier when captured inside a consumer inbox.</summary>
    public Guid? InboxMessageId { get; set; }

    /// <summary>Gets or sets the optional source receive endpoint name when captured inside a consumer inbox.</summary>
    public string? InboxEndpointName { get; set; }

    /// <summary>Gets or sets the outgoing messaging operation kind (<see cref="OutboxOperationKind.Send"/> or <see cref="OutboxOperationKind.Publish"/>).</summary>
    public OutboxOperationKind OperationKind { get; set; }

    /// <summary>Gets or sets the target destination endpoint name for sends, or <see cref="string.Empty"/> for publishes.</summary>
    public string EndpointName { get; set; } = string.Empty;

    /// <summary>Gets or sets the optional partition key for deterministic FIFO ordering.</summary>
    public string? PartitionKey { get; set; }

    /// <summary>Gets or sets the primary URN message type identifier.</summary>
    public string PrimaryMessageType { get; set; } = string.Empty;

    /// <summary>Gets or sets the JSON array of URN message type identifiers representing the full contract hierarchy.</summary>
    public string MessageTypesJson { get; set; } = "[]";

    /// <summary>Gets or sets the optional W3C <c>traceparent</c> captured at outbox enqueue time.</summary>
    public string? TraceParent { get; set; }

    /// <summary>Gets or sets the optional W3C <c>tracestate</c> captured at outbox enqueue time.</summary>
    public string? TraceState { get; set; }

    /// <summary>Gets or sets the canonical v1.0 UTF-8 JSON serialized <c>MessageEnvelope</c> payload bytes.</summary>
    public byte[] EnvelopeJsonUtf8 { get; set; } = [];

    /// <summary>Gets or sets the UTC timestamp when the outbox row was created.</summary>
    public DateTime CreatedAtUtc { get; set; }

    /// <summary>Gets or sets the UTC timestamp when delivery to the broker succeeded, or <see langword="null"/> if pending.</summary>
    public DateTime? DeliveredAtUtc { get; set; }

    /// <summary>Gets or sets the current lease holder identifier, or <see langword="null"/> if unlocked.</summary>
    public Guid? LockId { get; set; }

    /// <summary>Gets or sets the UTC expiration timestamp of the current delivery lease, or <see langword="null"/> if unlocked.</summary>
    public DateTime? LockedUntilUtc { get; set; }

    /// <summary>Gets or sets the number of failed delivery attempts recorded so far.</summary>
    public int AttemptCount { get; set; }

    /// <summary>Gets or sets the optional UTC timestamp before which the message must not be retried.</summary>
    public DateTime? NextAttemptAtUtc { get; set; }

    /// <summary>Gets or sets the optional secret-redacted diagnostic message from the last failed delivery attempt.</summary>
    public string? LastError { get; set; }

    /// <summary>Gets or sets the optional UUIDv7 cancellation token identifier for a scheduled outbox message.</summary>
    public Guid? ScheduleTokenId { get; set; }

    /// <summary>Gets or sets the optional UTC target enqueue timestamp for a scheduled outbox message.</summary>
    public DateTime? ScheduledEnqueueTimeUtc { get; set; }
}
