using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Default CLR-independent logical URN formatter following <c>urn:message:{namespace-slug}:{type-name-slug}:v{version}</c>
/// (<c>SPEC-05</c> Section 3.2, <c>ADR-002</c>). Never emits <c>Type.AssemblyQualifiedName</c>.
/// </summary>
public sealed partial class DefaultMessageTypeNameFormatter : IMessageTypeNameFormatter
{
    [GeneratedRegex("^urn:[a-z0-9][a-z0-9._\\-]{0,31}:[a-z0-9._\\-:]+$", RegexOptions.CultureInvariant)]
    private static partial Regex ValidUrnRegex();

    [GeneratedRegex("^urn:message:[a-z0-9._\\-]+:[a-z0-9._\\-]+:v[1-9][0-9]*$", RegexOptions.CultureInvariant)]
    private static partial Regex CanonicalMessageUrnRegex();

    [GeneratedRegex(":v([1-9][0-9]*)$", RegexOptions.CultureInvariant)]
    private static partial Regex UrnVersionSuffixRegex();

    /// <summary>
    /// Attempts to parse a trailing positive integer schema version (<c>:vN</c>) from <paramref name="urn"/>.
    /// </summary>
    /// <param name="urn">The logical URN string.</param>
    /// <param name="version">When this method returns <see langword="true"/>, receives the parsed schema version.</param>
    /// <returns><see langword="true"/> if a valid <c>:vN</c> suffix was found; otherwise <see langword="false"/>.</returns>
    public static bool TryParseVersionFromUrn(string? urn, out int version)
    {
        version = 1;
        if (string.IsNullOrWhiteSpace(urn))
        {
            return false;
        }

        Match match = UrnVersionSuffixRegex().Match(urn);
        return match.Success
            && int.TryParse(match.Groups[1].ValueSpan, NumberStyles.None, CultureInfo.InvariantCulture, out version)
            && version >= 1;
    }

    /// <summary>
    /// Maximum allowed logical URN length matching <c>[sb].[Subscriptions].[MessageType]</c> (<c>NVARCHAR(256)</c>).
    /// </summary>
    public const int MaxUrnLength = 256;

    /// <inheritdoc />
    public string FormatMessageType(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        MessageTypeAttribute? attr = messageType.GetCustomAttribute<MessageTypeAttribute>(inherit: false);
        if (attr is not null)
        {
            ValidateUrn(attr.Urn, requireCanonicalMessageFormat: false);
            return attr.Urn;
        }

        if (messageType.IsGenericType || messageType.ContainsGenericParameters)
        {
            throw new ServiceBrokerConfigurationException(
                $"Generic message type '{messageType.FullName}' must be annotated with an explicit [MessageType] attribute to ensure a stable wire URN.");
        }

        string namespaceSlug = string.IsNullOrWhiteSpace(messageType.Namespace)
            ? "global"
            : NormalizeNamespace(messageType.Namespace);

        string typeNameSlug = ToKebabCase(messageType.Name);
        string urn = $"urn:message:{namespaceSlug}:{typeNameSlug}:v1";

        ValidateUrn(urn, requireCanonicalMessageFormat: true);
        return urn;
    }

    /// <summary>
    /// Validates a logical message type URN against length, character allowlist, and anti-CLR-name rules.
    /// </summary>
    /// <param name="urn">The URN to validate.</param>
    /// <param name="requireCanonicalMessageFormat">Whether to enforce the strict <c>urn:message:...:vN</c> pattern.</param>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="urn"/> is invalid.</exception>
    public static void ValidateUrn(string? urn, bool requireCanonicalMessageFormat = false)
    {
        if (string.IsNullOrWhiteSpace(urn) || urn.Length > MaxUrnLength)
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid logical message type URN '{urn}'. URNs must be non-empty and at most {MaxUrnLength} characters.");
        }

        if (urn.Contains(", Version=", StringComparison.OrdinalIgnoreCase)
            || urn.Contains(", Culture=", StringComparison.OrdinalIgnoreCase)
            || urn.Contains(", PublicKeyToken=", StringComparison.OrdinalIgnoreCase)
            || urn.Contains('`', StringComparison.Ordinal))
        {
            throw new ServiceBrokerConfigurationException(
                $"Logical message type '{urn}' appears to contain a CLR assembly-qualified or generic mangled type name, which is strictly forbidden on the wire (ADR-002).");
        }

        Regex regex = requireCanonicalMessageFormat ? CanonicalMessageUrnRegex() : ValidUrnRegex();
        if (!regex.IsMatch(urn))
        {
            throw new ServiceBrokerConfigurationException(
                $"Logical message type URN '{urn}' does not match the required URN format.");
        }
    }

    /// <summary>
    /// Converts a PascalCase or camelCase identifier into lowercase kebab-case (e.g., <c>OrderSubmitted</c> -> <c>order-submitted</c>).
    /// </summary>
    /// <param name="value">The identifier to convert.</param>
    /// <returns>The kebab-case representation.</returns>
    public static string ToKebabCase(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);

        var sb = new StringBuilder(value.Length + 8);
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (c == '_')
            {
                if (sb.Length > 0 && sb[^1] != '-')
                {
                    sb.Append('-');
                }

                continue;
            }

            if (char.IsUpper(c))
            {
                bool hasPrevious = i > 0 && value[i - 1] != '_';
                bool prevIsLowerOrDigit = hasPrevious && (char.IsLower(value[i - 1]) || char.IsDigit(value[i - 1]));
                bool nextIsLower = i + 1 < value.Length && char.IsLower(value[i + 1]);

                if (sb.Length > 0 && sb[^1] != '-' && (prevIsLowerOrDigit || (hasPrevious && nextIsLower)))
                {
                    sb.Append('-');
                }

                sb.Append(char.ToLowerInvariant(c));
            }
            else if (char.IsLetterOrDigit(c) || c == '-')
            {
                sb.Append(char.ToLowerInvariant(c));
            }
        }

        return sb.ToString().Trim('-');
    }

    private static string NormalizeNamespace(string ns) =>
        ns.ToLowerInvariant().Replace('+', '.');
}

/// <summary>
/// Default kebab-case receive endpoint name formatter (e.g., <c>OrderSubmittedConsumer</c> -> <c>order-submitted</c>, <c>FR-017</c>).
/// </summary>
public sealed class KebabCaseEndpointNameFormatter : IEndpointNameFormatter
{
    /// <inheritdoc />
    public string FormatEndpointName(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);

        string name = consumerType.Name;
        const string suffix = "Consumer";
        if (name.Length > suffix.Length && name.EndsWith(suffix, StringComparison.Ordinal))
        {
            name = name[..^suffix.Length];
        }

        return DefaultMessageTypeNameFormatter.ToKebabCase(name);
    }
}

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

        string primaryUrn = _formatter.FormatMessageType(messageType);
        DefaultMessageTypeNameFormatter.ValidateUrn(primaryUrn, requireCanonicalMessageFormat: false);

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

/// <summary>
/// Metadata describing a registered logical message contract.
/// </summary>
/// <param name="ClrType">The .NET CLR contract type.</param>
/// <param name="PrimaryUrn">The primary logical URN identifier.</param>
/// <param name="MessageTypes">Ordered logical URN hierarchy (concrete type first, followed by opted-in base/interface URNs).</param>
/// <param name="SchemaVersion">The integer schema version (default 1).</param>
public sealed record RegisteredMessageType(
    Type ClrType,
    string PrimaryUrn,
    IReadOnlyList<string> MessageTypes,
    int SchemaVersion);
