using System.Text.Json;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

internal static class InMemoryEnvelopeDeserializer
{
    public static MessageEnvelope? TryDeserializeEnvelope(
        IMessageSerializer serializer,
        ReadOnlyMemory<byte> envelopeJsonUtf8)
    {
        ArgumentNullException.ThrowIfNull(serializer);

        if (envelopeJsonUtf8.IsEmpty)
        {
            return null;
        }

        try
        {
            return serializer.DeserializeEnvelope(envelopeJsonUtf8);
        }
        catch (Exception ex) when (ex is MessageSerializationException or MessageTooLargeException or JsonException or NotSupportedException)
        {
            return null;
        }
    }

    public static object? TryDeserializePayload(
        MessageEnvelope? envelope,
        MessageTypeRegistry registry,
        IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);

        if (envelope is null)
        {
            return null;
        }

        Type? targetType = ResolveConcreteClrType(envelope, registry);
        if (targetType is null)
        {
            return null;
        }

        try
        {
            return serializer.DeserializePayload(envelope.Payload, targetType);
        }
        catch (Exception ex) when (ex is MessageSerializationException or MessageTooLargeException or JsonException or NotSupportedException or InvalidOperationException)
        {
            return null;
        }
    }

    private static Type? ResolveConcreteClrType(MessageEnvelope envelope, MessageTypeRegistry registry)
    {
        if (!string.IsNullOrWhiteSpace(envelope.MessageType)
            && registry.TryGetClrType(envelope.MessageType, out Type? primaryType)
            && IsConcreteType(primaryType))
        {
            return primaryType;
        }

        for (int i = 0; i < envelope.MessageTypes.Count; i++)
        {
            if (registry.TryGetClrType(envelope.MessageTypes[i], out Type? candidateType)
                && IsConcreteType(candidateType))
            {
                return candidateType;
            }
        }

        return null;
    }

    private static bool IsConcreteType(Type? type) =>
        type is { IsAbstract: false, IsInterface: false };
}
