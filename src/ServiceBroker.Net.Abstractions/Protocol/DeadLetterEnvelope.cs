namespace ServiceBroker.Net.Protocol;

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
    string? RawBodyBase64)
{
    /// <summary>
    /// Current dead-letter envelope schema version.
    /// </summary>
    public const string CurrentVersion = "1.0";
}
