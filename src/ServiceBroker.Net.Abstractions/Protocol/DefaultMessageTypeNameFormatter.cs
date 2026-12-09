using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using ServiceBroker.Net.Exceptions;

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
