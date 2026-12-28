namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Mutable outgoing message metadata configured before serialization and send/publish execution (<c>FR-014</c>, <c>SPEC-06</c>).
/// </summary>
public class SendContext
{
    /// <summary>
    /// Gets or sets the unique time-ordered message identifier (defaults to <see cref="Guid.CreateVersion7()"/>).
    /// </summary>
    public Guid MessageId { get; set; } = Guid.CreateVersion7();

    /// <summary>
    /// Gets or sets the optional end-to-end workflow correlation identifier.
    /// </summary>
    public Guid? CorrelationId { get; set; }

    /// <summary>
    /// Gets or sets the optional causation identifier pointing to the triggering message.
    /// </summary>
    public Guid? CausationId { get; set; }

    /// <summary>
    /// Gets or sets the optional logical conversation identifier.
    /// </summary>
    public Guid? ConversationId { get; set; }

    /// <summary>
    /// Gets or sets the optional time-to-live used to compute <see cref="MessageEnvelope.ExpiresAt"/>.
    /// </summary>
    public TimeSpan? TimeToLive { get; set; }

    /// <summary>
    /// Gets or sets the optional future enqueue timestamp for durable scheduled delivery (normalized to UTC).
    /// When <see langword="null"/> or less than or equal to the current UTC time, the message is dispatched immediately.
    /// </summary>
    public DateTimeOffset? ScheduledEnqueueTime { get; set; }

    /// <summary>
    /// Gets or sets the optional caller-supplied schedule token identifier (for example, pre-allocated by a saga)
    /// used when scheduling a message for future delivery instead of generating a new UUIDv7 token.
    /// Cannot be <see cref="Guid.Empty"/> when specified.
    /// </summary>
    public Guid? ScheduleTokenId { get; set; }

    /// <summary>
    /// Gets or sets the optional partition key guaranteeing strict FIFO ordering across dialog pool slots.
    /// </summary>
    public string? PartitionKey { get; set; }

    /// <summary>
    /// Gets or sets the optional dot-delimited, case-sensitive routing key evaluated against topic subscription patterns.
    /// </summary>
    public string? RoutingKey { get; set; }

    /// <summary>
    /// Gets or sets the logical destination endpoint name for point-to-point send or request operations.
    /// </summary>
    public string? DestinationEndpoint { get; set; }

    /// <summary>
    /// Gets the mutable case-insensitive dictionary of custom message headers.
    /// </summary>
    public IDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
}
