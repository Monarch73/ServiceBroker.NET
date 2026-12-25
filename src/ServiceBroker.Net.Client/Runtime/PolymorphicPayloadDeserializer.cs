using System.Collections.Concurrent;
using System.Reflection;
using System.Text.Json;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Deserializes an envelope payload using the concrete registered CLR type when assignable to the requested contract
/// to preserve polymorphic dispatch across interface and base-class message contracts (<c>FR-028</c>),
/// including projecting <c>Fault&lt;TConcrete&gt;</c> events into <c>Fault&lt;TBase&gt;</c>.
/// </summary>
internal static class PolymorphicPayloadDeserializer
{
    private static readonly ConcurrentDictionary<(Type TargetInner, Type ConcreteInner), Func<object, object>> ProjectFaultCache = new();
    private static readonly ConcurrentDictionary<(Type TargetInner, Type ConcreteInner), Func<Fault, object, object>> AssembleFaultCache = new();

    private static readonly MethodInfo ProjectFaultMethod =
        typeof(PolymorphicPayloadDeserializer).GetMethod(nameof(ProjectFault), BindingFlags.Static | BindingFlags.NonPublic)!;

    private static readonly MethodInfo AssembleFaultMethod =
        typeof(PolymorphicPayloadDeserializer).GetMethod(nameof(AssembleFault), BindingFlags.Static | BindingFlags.NonPublic)!;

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
            && targetType.IsAssignableFrom(concreteType))
        {
            return (T)serializer.DeserializePayload(envelope.Payload, concreteType);
        }

        if (TryDeserializePolymorphicFault<T>(envelope, registry, serializer, out T? projected))
        {
            return projected!;
        }

        return (T)serializer.DeserializePayload(envelope.Payload, targetType);
    }

    private static bool TryDeserializePolymorphicFault<T>(
        MessageEnvelope envelope,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        out T? projected)
        where T : class
    {
        projected = null;
        Type targetType = typeof(T);
        if (!DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(targetType))
        {
            return false;
        }

        Type targetInner = targetType.GetGenericArguments()[0];

        // Case 1: Fault<TConcrete> is registered in MessageTypeRegistry (handles hash-truncated URNs too).
        if (registry.TryGetClrType(envelope.MessageType, out Type? registeredFaultType)
            && registeredFaultType is not null
            && DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(registeredFaultType))
        {
            Type concreteInner = registeredFaultType.GetGenericArguments()[0];
            if (IsAssignableConcreteType(concreteInner, targetInner))
            {
                object concreteFault = serializer.DeserializePayload(envelope.Payload, registeredFaultType);
                Func<object, object> projector = ProjectFaultCache.GetOrAdd(
                    (targetInner, concreteInner),
                    static key => ProjectFaultMethod
                        .MakeGenericMethod(key.TargetInner, key.ConcreteInner)
                        .CreateDelegate<Func<object, object>>());
                projected = (T)projector(concreteFault);
                return true;
            }
        }

        // Case 2: Only TConcrete is registered (e.g., cross-service Fault<TBase> subscriber).
        if (envelope.MessageType.StartsWith(DefaultMessageTypeNameFormatter.FaultUrnPrefix, StringComparison.Ordinal)
            && TryGetMessageProperty(envelope.Payload, out JsonElement messageElement))
        {
            string innerUrn = envelope.MessageType[DefaultMessageTypeNameFormatter.FaultUrnPrefix.Length..];
            Fault? baseFault = null;
            Type? concreteInner = null;

            if (registry.TryGetClrType(innerUrn, out Type? directMatch)
                && directMatch is not null
                && IsAssignableConcreteType(directMatch, targetInner))
            {
                concreteInner = directMatch;
            }
            else
            {
                // Fallback for SHA-256 truncated urn:fault: values: inspect untruncated Fault.FaultedMessageTypes.
                baseFault = (Fault)serializer.DeserializePayload(envelope.Payload, typeof(Fault));
                if (baseFault.FaultedMessageTypes is { Count: > 0 } faultedTypes)
                {
                    for (int i = 0; i < faultedTypes.Count; i++)
                    {
                        if (registry.TryGetClrType(faultedTypes[i], out Type? candidate)
                            && candidate is not null
                            && IsAssignableConcreteType(candidate, targetInner))
                        {
                            concreteInner = candidate;
                            break;
                        }
                    }
                }
            }

            if (concreteInner is not null)
            {
                baseFault ??= (Fault)serializer.DeserializePayload(envelope.Payload, typeof(Fault));
                object concreteMessage = serializer.DeserializePayload(messageElement, concreteInner);
                Func<Fault, object, object> assembler = AssembleFaultCache.GetOrAdd(
                    (targetInner, concreteInner),
                    static key => AssembleFaultMethod
                        .MakeGenericMethod(key.TargetInner, key.ConcreteInner)
                        .CreateDelegate<Func<Fault, object, object>>());
                projected = (T)assembler(baseFault, concreteMessage);
                return true;
            }
        }

        return false;
    }

    private static bool IsAssignableConcreteType(Type candidate, Type targetInner) =>
        candidate != targetInner
        && !candidate.IsInterface
        && !candidate.IsAbstract
        && targetInner.IsAssignableFrom(candidate);

    private static bool TryGetMessageProperty(JsonElement payload, out JsonElement messageElement)
    {
        messageElement = default;
        if (payload.ValueKind != JsonValueKind.Object)
        {
            return false;
        }

        foreach (JsonProperty property in payload.EnumerateObject())
        {
            if (string.Equals(property.Name, "message", StringComparison.OrdinalIgnoreCase))
            {
                messageElement = property.Value;
                return true;
            }
        }

        return false;
    }

    private static Fault<TTargetInner> ProjectFault<TTargetInner, TConcreteInner>(object concreteFaultObj)
        where TTargetInner : class
        where TConcreteInner : class, TTargetInner
    {
        var source = (Fault<TConcreteInner>)concreteFaultObj;
        return new Fault<TTargetInner>
        {
            FaultId = source.FaultId,
            FaultedMessageId = source.FaultedMessageId,
            Timestamp = source.Timestamp,
            FaultedMessageTypes = source.FaultedMessageTypes,
            Exceptions = source.Exceptions,
            Host = source.Host,
            Message = source.Message,
        };
    }

    private static Fault<TTargetInner> AssembleFault<TTargetInner, TConcreteInner>(Fault baseFault, object concreteMessage)
        where TTargetInner : class
        where TConcreteInner : class, TTargetInner =>
        new Fault<TTargetInner>
        {
            FaultId = baseFault.FaultId,
            FaultedMessageId = baseFault.FaultedMessageId,
            Timestamp = baseFault.Timestamp,
            FaultedMessageTypes = baseFault.FaultedMessageTypes,
            Exceptions = baseFault.Exceptions,
            Host = baseFault.Host,
            Message = (TConcreteInner)concreteMessage,
        };
}
