using System.Collections.Concurrent;
using System.Reflection;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Thread-safe registry mapping CLR message contracts to stable logical URN identifiers and polymorphic type hierarchies
/// (<c>FR-001</c>, <c>FR-002</c>, <c>FR-028</c>).
/// </summary>
public sealed class MessageTypeRegistry
{
    private readonly IMessageTypeNameFormatter _formatter;
    private readonly ConcurrentDictionary<Type, RegisteredMessageType> _byType = new();
    private readonly ConcurrentDictionary<string, Type> _byUrn = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageTypeRegistry"/> class.
    /// </summary>
    /// <param name="formatter">Optional custom URN formatter (defaults to <see cref="DefaultMessageTypeNameFormatter"/>).</param>
    public MessageTypeRegistry(IMessageTypeNameFormatter? formatter = null)
    {
        _formatter = formatter ?? new DefaultMessageTypeNameFormatter();
    }

    /// <summary>
    /// Registers a CLR message type and resolves its primary URN, schema version, and opted-in polymorphic URNs.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type.</typeparam>
    /// <returns>The registration metadata.</returns>
    public RegisteredMessageType Register<TMessage>() where TMessage : class =>
        Register(typeof(TMessage));

    /// <summary>
    /// Registers a CLR message type and resolves its primary URN, schema version, and opted-in polymorphic URNs.
    /// </summary>
    /// <param name="messageType">The message contract CLR type.</param>
    /// <returns>The registration metadata.</returns>
    /// <exception cref="DuplicateMessageTypeException">Thrown when two distinct CLR types map to the same URN.</exception>
    public RegisteredMessageType Register(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        if (_byType.TryGetValue(messageType, out RegisteredMessageType? existing))
        {
            return existing;
        }

        DefaultMessageTypeNameFormatter.ThrowIfBatchContractType(messageType);

        if (DefaultMessageTypeNameFormatter.IsClosedGenericFaultType(messageType))
        {
            return RegisterFaultOfT(messageType);
        }

        string primaryUrn = _formatter.FormatMessageType(messageType);
        DefaultMessageTypeNameFormatter.ValidateUrn(primaryUrn, requireCanonicalMessageFormat: false);

        if (DefaultMessageTypeNameFormatter.IsFaultUrn(primaryUrn)
            && !DefaultMessageTypeNameFormatter.IsFaultMessageType(messageType))
        {
            throw new ServiceBrokerConfigurationException(
                $"Message type '{messageType.FullName}' resolved to reserved fault URN '{primaryUrn}'. Only Fault and Fault<TMessage> may use fault URNs.");
        }

        Type boundType = _byUrn.GetOrAdd(primaryUrn, messageType);
        if (boundType != messageType)
        {
            throw new DuplicateMessageTypeException(primaryUrn, boundType, messageType);
        }

        try
        {
            MessageTypeAttribute? attr = messageType.GetCustomAttribute<MessageTypeAttribute>(inherit: false);
            int schemaVersion = attr?.Version
                ?? (DefaultMessageTypeNameFormatter.TryParseVersionFromUrn(primaryUrn, out int parsed) ? parsed : 1);
            List<string> hierarchy = [primaryUrn];

            // Opt-in polymorphic base types & interfaces (annotated with [MessageType], avoiding framework interfaces like IEquatable<T>)
            Type? baseType = messageType.BaseType;
            while (baseType is not null && baseType != typeof(object))
            {
                if (baseType.GetCustomAttribute<MessageTypeAttribute>(inherit: false) is not null)
                {
                    string baseUrn = Register(baseType).PrimaryUrn;
                    if (!hierarchy.Contains(baseUrn, StringComparer.Ordinal))
                    {
                        hierarchy.Add(baseUrn);
                    }
                }

                baseType = baseType.BaseType;
            }

            foreach (Type iface in messageType.GetInterfaces())
            {
                if (iface.GetCustomAttribute<MessageTypeAttribute>(inherit: false) is not null)
                {
                    string ifaceUrn = Register(iface).PrimaryUrn;
                    if (!hierarchy.Contains(ifaceUrn, StringComparer.Ordinal))
                    {
                        hierarchy.Add(ifaceUrn);
                    }
                }
            }

            var registration = new RegisteredMessageType(messageType, primaryUrn, hierarchy, schemaVersion);
            _byType[messageType] = registration;
            return registration;
        }
        catch
        {
            _byUrn.TryRemove(new KeyValuePair<string, Type>(primaryUrn, messageType));
            throw;
        }
    }

    private RegisteredMessageType RegisterFaultOfT(Type faultType)
    {
        Type innerType = faultType.GetGenericArguments()[0];
        if (DefaultMessageTypeNameFormatter.IsFaultMessageType(innerType))
        {
            throw new ServiceBrokerConfigurationException(
                $"Nested fault message type '{faultType.FullName}' is prohibited. Fault<Fault> and Fault<Fault<T>> are not supported.");
        }

        RegisteredMessageType innerRegistration = Register(innerType);
        string primaryUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(innerRegistration.PrimaryUrn);
        DefaultMessageTypeNameFormatter.ValidateUrn(primaryUrn, requireCanonicalMessageFormat: false);

        Type boundType = _byUrn.GetOrAdd(primaryUrn, faultType);
        if (boundType != faultType)
        {
            throw new DuplicateMessageTypeException(primaryUrn, boundType, faultType);
        }

        try
        {
            int schemaVersion = DefaultMessageTypeNameFormatter.TryParseVersionFromUrn(primaryUrn, out int parsed) ? parsed : 1;
            List<string> hierarchy = [primaryUrn];

            foreach (string innerUrn in innerRegistration.MessageTypes)
            {
                string faultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(innerUrn);
                if (!hierarchy.Contains(faultUrn, StringComparer.Ordinal))
                {
                    hierarchy.Add(faultUrn);
                }
            }

            if (!hierarchy.Contains(Fault.MessageTypeUrn, StringComparer.Ordinal))
            {
                hierarchy.Add(Fault.MessageTypeUrn);
            }

            var registration = new RegisteredMessageType(faultType, primaryUrn, hierarchy, schemaVersion);
            _byType[faultType] = registration;
            return registration;
        }
        catch
        {
            _byUrn.TryRemove(new KeyValuePair<string, Type>(primaryUrn, faultType));
            throw;
        }
    }

    /// <summary>
    /// Resolves the CLR type bound to <paramref name="urn"/>, if registered.
    /// </summary>
    /// <param name="urn">The logical message type URN.</param>
    /// <param name="messageType">The resolved CLR type, or <see langword="null"/> if unregistered.</param>
    /// <returns><see langword="true"/> if found; otherwise <see langword="false"/>.</returns>
    public bool TryGetClrType(string urn, out Type? messageType) =>
        _byUrn.TryGetValue(urn, out messageType);

    /// <summary>
    /// Gets the primary URN for <typeparamref name="TMessage"/>, registering it if not yet registered.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type.</typeparam>
    /// <returns>The logical URN string.</returns>
    public string GetMessageTypeUrn<TMessage>() where TMessage : class =>
        Register<TMessage>().PrimaryUrn;
}
