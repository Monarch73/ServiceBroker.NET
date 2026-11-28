using System.Text.Json;

namespace ServiceBroker.Net;

/// <summary>
/// Canonical v1.0 wire message envelope serialized as UTF-8 JSON without BOM (<c>SPEC-05</c>, <c>ADR-002</c>).
/// </summary>
public sealed record MessageEnvelope
{
    /// <summary>
    /// Gets the protocol envelope version (always <c>"1.0"</c> for v1.x).
    /// </summary>
    public string EnvelopeVersion { get; init; } = "1.0";

    /// <summary>
    /// Gets the unique time-ordered message identifier (UUIDv7).
    /// </summary>
    public required Guid MessageId { get; init; }

    /// <summary>
    /// Gets the primary logical URN message type identifier (never a CLR <c>AssemblyQualifiedName</c>).
    /// </summary>
    public required string MessageType { get; init; }

    /// <summary>
    /// Gets the ordered list of logical message types satisfied by this payload (concrete type first, followed by opted-in polymorphic base types/interfaces).
    /// </summary>
    public IReadOnlyList<string> MessageTypes { get; init; } = [];

    /// <summary>
    /// Gets the integer schema version of the payload contract (default <c>1</c>).
    /// </summary>
    public int SchemaVersion { get; init; } = 1;

    /// <summary>
    /// Gets the end-to-end business workflow correlation identifier.
    /// </summary>
    public Guid? CorrelationId { get; init; }

    /// <summary>
    /// Gets the message identifier of the directly preceding message that triggered this message.
    /// </summary>
    public Guid? CausationId { get; init; }

    /// <summary>
    /// Gets the logical conversation identifier.
    /// </summary>
    public Guid? ConversationId { get; init; }

    /// <summary>
    /// Gets the UTC timestamp when the message was created.
    /// </summary>
    public required DateTimeOffset SentAt { get; init; }

    /// <summary>
    /// Gets the optional UTC expiration timestamp derived from <c>TimeToLive</c>.
    /// </summary>
    public DateTimeOffset? ExpiresAt { get; init; }

    /// <summary>
    /// Gets the originating application name or Service Broker service URI.
    /// </summary>
    public required string SourceService { get; init; }

    /// <summary>
    /// Gets the target Service Broker service URI for point-to-point sends, or <see langword="null"/> for multicast publishes.
    /// </summary>
    public string? DestinationService { get; init; }

    /// <summary>
    /// Gets the reply service URI for Request/Response messages.
    /// </summary>
    public string? ResponseService { get; init; }

    /// <summary>
    /// Gets the payload MIME media type (default <c>"application/json; charset=utf-8"</c>).
    /// </summary>
    public string ContentType { get; init; } = "application/json; charset=utf-8";

    /// <summary>
    /// Gets the extensible string key-value dictionary for system (<c>sb-*</c>), tracing, and application headers.
    /// </summary>
    public IReadOnlyDictionary<string, string> Headers { get; init; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets the serialized domain message payload.
    /// </summary>
    public required JsonElement Payload { get; init; }
}

/// <summary>
/// Categorizes why a message was routed to a native Service Broker Dead-Letter Queue (<c>SPEC-08</c>).
/// </summary>
public enum DeadLetterReason
{
    /// <summary>All immediate and delayed retry attempts were exhausted.</summary>
    RetryExhausted = 1,

    /// <summary>The consumer threw a non-retryable exception matched by <c>Ignore&lt;T&gt;</c> or a <c>None</c> policy.</summary>
    NonRetryableException = 2,

    /// <summary>The raw bytes or JSON envelope could not be deserialized.</summary>
    DeserializationFailed = 3,

    /// <summary>No consumer was registered for the message's logical type on the receiving endpoint.</summary>
    UnhandledMessageType = 4,

    /// <summary>The message expired (<c>ExpiresAt &lt; UtcNow</c>) before consumption.</summary>
    MessageExpired = 5,

    /// <summary>The message triggered repeated rollbacks or client crashes and was quarantined by <c>PoisonMessageGuard</c>.</summary>
    PoisonMessageQuarantined = 6,
}

/// <summary>
/// Sanitized fault diagnostic metadata attached to dead-lettered messages (<c>SPEC-05</c>).
/// </summary>
/// <param name="ExceptionType">Full exception type name.</param>
/// <param name="Message">Sanitized exception message (truncated to 2048 chars).</param>
/// <param name="StackTrace">Optional stack trace (omitted by default in production).</param>
/// <param name="RetryAttempts">Immediate retry attempts executed.</param>
/// <param name="RedeliveryAttempts">Delayed redelivery attempts executed.</param>
/// <param name="HostName">Host or container name where the fault occurred.</param>
public sealed record FaultMetadata(
    string ExceptionType,
    string Message,
    string? StackTrace,
    int RetryAttempts,
    int RedeliveryAttempts,
    string HostName);

/// <summary>
/// Canonical wrapper stored in native Dead-Letter Queues (<c>//servicebroker.net/v1/messages/dlq</c>).
/// </summary>
/// <param name="DlqVersion">DLQ envelope schema version (<c>"1.0"</c>).</param>
/// <param name="DeadLetteredAt">UTC timestamp when the message was dead-lettered.</param>
/// <param name="Reason">Terminal dead-letter reason.</param>
/// <param name="OriginalEndpoint">Original receive endpoint name.</param>
/// <param name="OriginalService">Original Service Broker service URI.</param>
/// <param name="OriginalConversationHandle">SQL Server conversation handle from the original receive.</param>
/// <param name="OriginalMessageSequenceNumber">SQL Server message sequence number from the original receive.</param>
/// <param name="Fault">Sanitized fault diagnostics.</param>
/// <param name="OriginalEnvelope">Parsed original envelope when valid UTF-8 JSON, otherwise <see langword="null"/>.</param>
/// <param name="RawBodyBase64">Base64-encoded raw bytes when the original body was corrupt/non-JSON, otherwise <see langword="null"/>.</param>
public sealed record DeadLetterEnvelope(
    string DlqVersion,
    DateTimeOffset DeadLetteredAt,
    DeadLetterReason Reason,
    string OriginalEndpoint,
    string OriginalService,
    Guid OriginalConversationHandle,
    long OriginalMessageSequenceNumber,
    FaultMetadata Fault,
    MessageEnvelope? OriginalEnvelope,
    string? RawBodyBase64);

/// <summary>
/// Canonical fault payload returned over Request/Response dialogs when a responder fails terminally (<c>SPEC-05</c> Section 5.2).
/// </summary>
/// <param name="RequestMessageId">The originating request message identifier.</param>
/// <param name="FaultedAt">UTC timestamp of the terminal fault.</param>
/// <param name="ExceptionType">Remote exception type name.</param>
/// <param name="Message">Sanitized remote error message.</param>
/// <param name="ErrorCode">Optional domain error code.</param>
[MessageType("urn:message:servicebroker.net:request-fault:v1")]
public sealed record RequestFaultPayload(
    Guid RequestMessageId,
    DateTimeOffset FaultedAt,
    string ExceptionType,
    string Message,
    string? ErrorCode = null);
