using System.Text.Json;
using System.Text.Json.Nodes;

namespace ServiceBroker.Net;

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
    /// Gets or sets the optional partition key guaranteeing strict FIFO ordering across dialog pool slots.
    /// </summary>
    public string? PartitionKey { get; set; }

    /// <summary>
    /// Gets the mutable case-insensitive dictionary of custom message headers.
    /// </summary>
    public IDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
}

/// <summary>
/// Typed outgoing send context carrying <typeparamref name="TMessage"/>.
/// </summary>
/// <typeparam name="TMessage">The outgoing message contract type.</typeparam>
/// <param name="message">The outgoing message payload.</param>
public sealed class SendContext<TMessage>(TMessage message) : SendContext
    where TMessage : class
{
    /// <summary>
    /// Gets the strongly typed outgoing message payload.
    /// </summary>
    public TMessage Message { get; } = message ?? throw new ArgumentNullException(nameof(message));
}

/// <summary>
/// Typed outgoing publish context carrying <typeparamref name="TMessage"/>.
/// </summary>
/// <typeparam name="TMessage">The outgoing event contract type.</typeparam>
/// <param name="message">The outgoing event payload.</param>
public sealed class PublishContext<TMessage>(TMessage message) : SendContext
    where TMessage : class
{
    /// <summary>
    /// Gets the strongly typed outgoing event payload.
    /// </summary>
    public TMessage Message { get; } = message ?? throw new ArgumentNullException(nameof(message));
}

/// <summary>
/// Formats logical URN message type identifiers for CLR message contracts without emitting assembly names (<c>FR-002</c>).
/// </summary>
public interface IMessageTypeNameFormatter
{
    /// <summary>
    /// Formats a stable, CLR-independent logical URN identifier for <paramref name="messageType"/>.
    /// </summary>
    /// <param name="messageType">The message contract CLR type.</param>
    /// <returns>The validated logical URN string.</returns>
    string FormatMessageType(Type messageType);
}

/// <summary>
/// Formats convention-based receive endpoint names from consumer CLR types (<c>FR-017</c>).
/// </summary>
public interface IEndpointNameFormatter
{
    /// <summary>
    /// Formats a lowercase endpoint slug for <paramref name="consumerType"/>.
    /// </summary>
    /// <param name="consumerType">The consumer CLR type.</param>
    /// <returns>A valid lowercase endpoint name.</returns>
    string FormatEndpointName(Type consumerType);
}

/// <summary>
/// Pluggable envelope and payload serializer (default implementation uses <c>System.Text.Json</c>, <c>FR-003</c>).
/// </summary>
public interface IMessageSerializer
{
    /// <summary>
    /// Gets the MIME content type produced by this serializer.
    /// </summary>
    string ContentType { get; }

    /// <summary>
    /// Serializes a <see cref="MessageEnvelope"/> to UTF-8 bytes without BOM, enforcing payload size limits.
    /// </summary>
    /// <param name="envelope">The envelope to serialize.</param>
    /// <returns>Serialized UTF-8 bytes.</returns>
    ReadOnlyMemory<byte> SerializeEnvelope(MessageEnvelope envelope);

    /// <summary>
    /// Deserializes a <see cref="MessageEnvelope"/> from raw UTF-8 bytes, validating size and required fields.
    /// </summary>
    /// <param name="body">The raw UTF-8 message body bytes.</param>
    /// <returns>The deserialized <see cref="MessageEnvelope"/>.</returns>
    MessageEnvelope DeserializeEnvelope(ReadOnlyMemory<byte> body);

    /// <summary>
    /// Serializes a strongly typed payload object into a detached <see cref="JsonElement"/>.
    /// </summary>
    /// <param name="message">The payload object instance.</param>
    /// <param name="messageType">The CLR type of <paramref name="message"/>.</param>
    /// <returns>A <see cref="JsonElement"/> representation of <paramref name="message"/>.</returns>
    JsonElement SerializePayload(object message, Type messageType);

    /// <summary>
    /// Deserializes a <see cref="JsonElement"/> payload into the specified CLR <paramref name="targetType"/>.
    /// </summary>
    /// <param name="payload">The JSON payload element.</param>
    /// <param name="targetType">The target CLR type.</param>
    /// <returns>The deserialized payload object.</returns>
    object DeserializePayload(JsonElement payload, Type targetType);
}

/// <summary>
/// Transforms an older JSON message payload version into a newer contract schema prior to deserialization (<c>FR-005</c>).
/// </summary>
public interface IMessageUpcaster
{
    /// <summary>
    /// Gets the logical URN message type accepted by this upcaster (e.g., <c>urn:message:orders:order-submitted:v1</c>).
    /// </summary>
    string SourceMessageType { get; }

    /// <summary>
    /// Gets the logical URN message type produced by this upcaster (e.g., <c>urn:message:orders:order-submitted:v2</c>).
    /// </summary>
    string TargetMessageType { get; }

    /// <summary>
    /// Transforms the JSON payload node from <see cref="SourceMessageType"/> to <see cref="TargetMessageType"/>.
    /// </summary>
    /// <param name="payload">The incoming JSON payload node.</param>
    /// <param name="headers">Read-only envelope headers for contextual upcasting.</param>
    /// <returns>The transformed JSON payload node.</returns>
    JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers);
}
