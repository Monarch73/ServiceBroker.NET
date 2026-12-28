using System.Text.Json;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Canonical v1.0 wire message envelope serialized as UTF-8 JSON without BOM (<c>SPEC-05</c>, <c>ADR-002</c>).
/// </summary>
public sealed record MessageEnvelope
{
    /// <summary>
    /// Current canonical wire message envelope protocol version.
    /// </summary>
    public const string CurrentVersion = "1.0";

    /// <summary>
    /// Supported major version prefix for wire message envelopes.
    /// </summary>
    public const string SupportedVersionPrefix = "1.";

    /// <summary>
    /// Gets the protocol envelope version (always <c>"1.0"</c> for v1.x).
    /// </summary>
    public string EnvelopeVersion { get; init; } = CurrentVersion;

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
    /// Gets the optional dot-delimited routing key, mirrored in the <see cref="ServiceBrokerHeaders.RoutingKey"/> header.
    /// </summary>
    public string? RoutingKey { get; init; }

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
