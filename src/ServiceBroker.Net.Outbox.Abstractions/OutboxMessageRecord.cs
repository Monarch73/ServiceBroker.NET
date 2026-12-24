namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Immutable provider-agnostic snapshot of a persisted transactional outbox message.
/// </summary>
/// <param name="SequenceNumber">Monotonically increasing storage-assigned sequence number ordering delivery.</param>
/// <param name="MessageId">Unique envelope message identifier (UUIDv7).</param>
/// <param name="OutboxId">Optional Bus Outbox unit-of-work identifier grouping messages committed together.</param>
/// <param name="InboxMessageId">Optional source incoming message identifier when captured inside a consumer inbox.</param>
/// <param name="InboxEndpointName">Optional source receive endpoint name when captured inside a consumer inbox.</param>
/// <param name="OperationKind">The outgoing operation kind (<see cref="OutboxOperationKind.Send"/> or <see cref="OutboxOperationKind.Publish"/>).</param>
/// <param name="EndpointName">Target destination endpoint name for sends, or <see cref="string.Empty"/> for publishes.</param>
/// <param name="PartitionKey">Optional partition key for deterministic FIFO ordering.</param>
/// <param name="PrimaryMessageType">Primary URN message type identifier.</param>
/// <param name="MessageTypes">Complete ordered list of URN message type identifiers.</param>
/// <param name="EnvelopeJsonUtf8">Canonical v1.0 UTF-8 JSON serialized <c>MessageEnvelope</c> bytes.</param>
/// <param name="CreatedAtUtc">UTC timestamp when the outbox row was created.</param>
/// <param name="DeliveredAtUtc">UTC timestamp when delivery to the broker succeeded, or <see langword="null"/> if pending.</param>
/// <param name="LockId">Current lease holder identifier, or <see langword="null"/> if unlocked.</param>
/// <param name="LockedUntilUtc">UTC expiration timestamp of the current delivery lease, or <see langword="null"/> if unlocked.</param>
/// <param name="AttemptCount">Number of failed delivery attempts recorded so far.</param>
/// <param name="NextAttemptAtUtc">Optional UTC timestamp before which the message must not be retried.</param>
/// <param name="LastError">Optional secret-redacted diagnostic message from the last failed delivery attempt.</param>
/// <param name="TraceParent">Optional W3C <c>traceparent</c> value captured at outbox enqueue time.</param>
/// <param name="TraceState">Optional W3C <c>tracestate</c> value captured at outbox enqueue time.</param>
/// <param name="ScheduleTokenId">Optional UUIDv7 cancellation token identifier when the outbox row is scheduled for future delivery.</param>
/// <param name="ScheduledEnqueueTimeUtc">Optional normalized UTC target enqueue timestamp when the outbox row is scheduled for future delivery.</param>
public sealed record OutboxMessageRecord(
    long SequenceNumber,
    Guid MessageId,
    Guid? OutboxId,
    Guid? InboxMessageId,
    string? InboxEndpointName,
    OutboxOperationKind OperationKind,
    string EndpointName,
    string? PartitionKey,
    string PrimaryMessageType,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? DeliveredAtUtc = null,
    Guid? LockId = null,
    DateTimeOffset? LockedUntilUtc = null,
    int AttemptCount = 0,
    DateTimeOffset? NextAttemptAtUtc = null,
    string? LastError = null,
    string? TraceParent = null,
    string? TraceState = null,
    Guid? ScheduleTokenId = null,
    DateTimeOffset? ScheduledEnqueueTimeUtc = null);
