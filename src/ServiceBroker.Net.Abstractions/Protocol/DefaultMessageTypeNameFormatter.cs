using System.Globalization;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Default CLR-independent logical URN formatter following <c>urn:message:{namespace-slug}:{type-name-slug}:v{version}</c>
/// (<c>SPEC-05</c> Section 3.2, <c>ADR-002</c>). Never emits <c>Type.AssemblyQualifiedName</c>.
/// </summary>
public sealed partial class DefaultMessageTypeNameFormatter : IMessageTypeNameFormatter
{
    /// <summary>
    /// Maximum allowed logical URN length matching <c>[sb].[Subscriptions].[MessageType]</c> (<c>NVARCHAR(256)</c>).
    /// </summary>
    public const int MaxUrnLength = 256;

    /// <summary>
    /// Reserved URN prefix for derived <see cref="Fault{TMessage}"/> event contracts.
    /// </summary>
    public const string FaultUrnPrefix = "urn:fault:";

    private const int TruncatedHashByteLength = 16;

    [GeneratedRegex("^urn:[a-z0-9][a-z0-9._\\-]{0,31}:[a-z0-9._\\-:]+$", RegexOptions.CultureInvariant)]
    private static partial Regex ValidUrnRegex();

    [GeneratedRegex("^urn:message:[a-z0-9._\\-]+:[a-z0-9._\\-]+:v[1-9][0-9]*$", RegexOptions.CultureInvariant)]
    private static partial Regex CanonicalMessageUrnRegex();

    [GeneratedRegex(":v([1-9][0-9]*)$", RegexOptions.CultureInvariant)]
    private static partial Regex UrnVersionSuffixRegex();

    /// <summary>
    /// Formats the deterministic fault event URN for <paramref name="innerMessageUrn"/>.
    /// If the prefixed URN exceeds <see cref="MaxUrnLength"/>, truncates the prefix and appends a
    /// deterministic 32-character lowercase SHA-256 hex suffix.
    /// </summary>
    /// <param name="innerMessageUrn">The logical URN of the faulted inner message contract.</param>
    /// <returns>The derived fault event URN (at most <see cref="MaxUrnLength"/> characters).</returns>
    /// <exception cref="ServiceBrokerConfigurationException">
    /// Thrown when <paramref name="innerMessageUrn"/> is invalid or is already a fault URN.
    /// </exception>
    public static string FormatFaultUrn(string innerMessageUrn)
    {
        ValidateUrn(innerMessageUrn, requireCanonicalMessageFormat: false);

        if (IsFaultUrn(innerMessageUrn))
        {
            throw new ServiceBrokerConfigurationException(
                $"Nested fault URN '{innerMessageUrn}' is prohibited. Fault<Fault> and Fault<Fault<T>> are not supported.");
        }

        string candidate = $"{FaultUrnPrefix}{innerMessageUrn}";
        if (candidate.Length <= MaxUrnLength)
        {
            return candidate;
        }

        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(innerMessageUrn));
        string hashSuffix = Convert.ToHexStringLower(hash.AsSpan(0, TruncatedHashByteLength));
        int maxPrefixLength = MaxUrnLength - 1 - hashSuffix.Length;
        string truncated = $"{candidate[..maxPrefixLength]}:{hashSuffix}";
        ValidateUrn(truncated, requireCanonicalMessageFormat: false);
        return truncated;
    }

    /// <summary>
    /// Determines whether <paramref name="urn"/> represents a <see cref="Fault"/> or <see cref="Fault{TMessage}"/> contract.
    /// </summary>
    /// <param name="urn">The logical URN to inspect.</param>
    /// <returns><see langword="true"/> if <paramref name="urn"/> is a fault URN; otherwise <see langword="false"/>.</returns>
    public static bool IsFaultUrn(string? urn) =>
        !string.IsNullOrEmpty(urn)
        && (urn.StartsWith(FaultUrnPrefix, StringComparison.Ordinal)
            || string.Equals(urn, Fault.MessageTypeUrn, StringComparison.Ordinal));

    /// <summary>
    /// Determines whether <paramref name="messageType"/> is a closed generic <see cref="Batch{TMessage}"/> wrapper.
    /// </summary>
    /// <param name="messageType">The CLR type to inspect.</param>
    /// <returns><see langword="true"/> if <paramref name="messageType"/> is a closed <see cref="Batch{TMessage}"/>; otherwise <see langword="false"/>.</returns>
    public static bool IsClosedGenericBatchType(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        return messageType.IsGenericType
            && !messageType.IsGenericTypeDefinition
            && messageType.GetGenericTypeDefinition() == typeof(Batch<>);
    }

    /// <summary>
    /// Determines whether <paramref name="messageType"/> is a closed generic <see cref="Fault{TMessage}"/> contract.
    /// </summary>
    /// <param name="messageType">The CLR message contract type.</param>
    /// <returns><see langword="true"/> if <paramref name="messageType"/> is a closed <see cref="Fault{TMessage}"/>; otherwise <see langword="false"/>.</returns>
    public static bool IsClosedGenericFaultType(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        return messageType.IsGenericType
            && !messageType.IsGenericTypeDefinition
            && messageType.GetGenericTypeDefinition() == typeof(Fault<>);
    }

    /// <summary>
    /// Determines whether <paramref name="envelope"/> represents a fault event based on its primary URN,
    /// polymorphic URN hierarchy, or <c>sb-message-kind</c> header.
    /// </summary>
    /// <param name="envelope">The message envelope to inspect.</param>
    /// <returns><see langword="true"/> if <paramref name="envelope"/> is a fault envelope; otherwise <see langword="false"/>.</returns>
    public static bool IsFaultEnvelope(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        if (IsFaultUrn(envelope.MessageType))
        {
            return true;
        }

        if (envelope.MessageTypes is { Count: > 0 } types)
        {
            for (int i = 0; i < types.Count; i++)
            {
                if (IsFaultUrn(types[i]))
                {
                    return true;
                }
            }
        }

        return envelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
            && string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Fault, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Derives the ordered, distinct fault event URN hierarchy for <paramref name="sourceTypes"/>,
    /// ending with the catch-all <see cref="Fault.MessageTypeUrn"/>.
    /// </summary>
    /// <param name="sourceTypes">The logical URNs of the faulted message contract hierarchy.</param>
    /// <returns>The derived fault event URNs.</returns>
    public static IReadOnlyList<string> DeriveFaultMessageTypes(IReadOnlyList<string> sourceTypes)
    {
        ArgumentNullException.ThrowIfNull(sourceTypes);

        var faultMessageTypes = new List<string>(sourceTypes.Count + 1);
        for (int i = 0; i < sourceTypes.Count; i++)
        {
            string faultUrn = FormatFaultUrn(sourceTypes[i]);
            if (!faultMessageTypes.Contains(faultUrn, StringComparer.Ordinal))
            {
                faultMessageTypes.Add(faultUrn);
            }
        }

        if (!faultMessageTypes.Contains(Fault.MessageTypeUrn, StringComparer.Ordinal))
        {
            faultMessageTypes.Add(Fault.MessageTypeUrn);
        }

        return faultMessageTypes;
    }

    /// <summary>
    /// Attempts to derive the set of allowed fault URNs for <paramref name="envelope"/> without throwing
    /// if the envelope contains invalid or already-faulted URNs.
    /// </summary>
    /// <param name="envelope">The original faulted message envelope.</param>
    /// <param name="allowedFaultUrns">Receives the set of allowed fault URNs, always including <see cref="Fault.MessageTypeUrn"/>.</param>
    /// <returns><see langword="true"/> if all source URNs were valid for fault derivation; otherwise <see langword="false"/>.</returns>
    public static bool TryDeriveAllowedFaultUrns(MessageEnvelope envelope, out HashSet<string> allowedFaultUrns)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        allowedFaultUrns = new HashSet<string>(StringComparer.Ordinal)
        {
            Fault.MessageTypeUrn,
        };

        IReadOnlyList<string> sourceTypes = envelope.MessageTypes is { Count: > 0 }
            ? envelope.MessageTypes
            : [envelope.MessageType];

        for (int i = 0; i < sourceTypes.Count; i++)
        {
            try
            {
                allowedFaultUrns.Add(FormatFaultUrn(sourceTypes[i]));
            }
            catch (ServiceBrokerConfigurationException)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Determines whether <paramref name="messageType"/> is <see cref="Fault"/> or derives from <see cref="Fault"/>.
    /// </summary>
    /// <param name="messageType">The CLR message contract type.</param>
    /// <returns><see langword="true"/> if <paramref name="messageType"/> is a fault contract; otherwise <see langword="false"/>.</returns>
    public static bool IsFaultMessageType(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        return typeof(Fault).IsAssignableFrom(messageType);
    }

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
    /// Validates that <paramref name="messageType"/> is not a <see cref="Batch{TMessage}"/> or nested
    /// <see cref="Batch{TMessage}"/> wrapper, since batch wrappers are client-side collection types rather than wire contracts.
    /// </summary>
    /// <param name="messageType">The CLR type to validate.</param>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="messageType"/> is a closed <see cref="Batch{TMessage}"/> type.</exception>
    internal static void ThrowIfBatchContractType(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        if (!IsClosedGenericBatchType(messageType))
        {
            return;
        }

        Type innerType = messageType.GetGenericArguments()[0];
        if (IsClosedGenericBatchType(innerType))
        {
            throw new ServiceBrokerConfigurationException(
                $"Nested batch wrapper type '{messageType.FullName}' is prohibited. Batch<TMessage> is a client-side collection wrapper, not a wire message contract.");
        }

        throw new ServiceBrokerConfigurationException(
            $"Batch wrapper type '{messageType.FullName}' cannot be used as a wire message contract. Batch<TMessage> is a client-side collection wrapper; use the inner message contract '{innerType.FullName}' instead.");
    }

    /// <inheritdoc />
    public string FormatMessageType(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        ThrowIfBatchContractType(messageType);

        if (IsClosedGenericFaultType(messageType))
        {
            Type innerType = messageType.GetGenericArguments()[0];
            if (IsFaultMessageType(innerType))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Nested fault message type '{messageType.FullName}' is prohibited. Fault<Fault> and Fault<Fault<T>> are not supported.");
            }

            string innerUrn = FormatMessageType(innerType);
            return FormatFaultUrn(innerUrn);
        }

        MessageTypeAttribute? attr = messageType.GetCustomAttribute<MessageTypeAttribute>(inherit: false);
        if (attr is not null)
        {
            ValidateUrn(attr.Urn, requireCanonicalMessageFormat: false);
            if (IsFaultUrn(attr.Urn) && !IsFaultMessageType(messageType))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Message type '{messageType.FullName}' uses reserved fault URN '{attr.Urn}'. Only Fault and Fault<TMessage> may use fault URNs.");
            }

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
