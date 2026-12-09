using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Deserializes an envelope payload using the concrete registered CLR type when assignable to the requested contract
/// to preserve polymorphic dispatch across interface and base-class message contracts (<c>FR-028</c>).
/// </summary>
internal static class PolymorphicPayloadDeserializer
{
    public static T Deserialize<T>(
        MessageEnvelope envelope,
        MessageTypeRegistry registry,
        IMessageSerializer serializer)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);

        Type targetType = typeof(T);
        if (registry.TryGetClrType(envelope.MessageType, out Type? concreteType)
            && concreteType is not null
            && !concreteType.IsInterface
            && !concreteType.IsAbstract
            && typeof(T).IsAssignableFrom(concreteType))
        {
            targetType = concreteType;
        }

        return (T)serializer.DeserializePayload(envelope.Payload, targetType);
    }
}
