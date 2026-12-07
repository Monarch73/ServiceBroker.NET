using System.Text.Json;

namespace ServiceBroker.Net.Protocol;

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
