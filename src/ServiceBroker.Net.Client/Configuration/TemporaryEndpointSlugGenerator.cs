using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace ServiceBroker.Net.Client.Configuration;

internal static partial class TemporaryEndpointSlugGenerator
{
    private const string FallbackPrefix = "ep";
    private const int MaxSlugLength = 64;
    private const int InstanceHashLength = 12;
    private const int PrefixHashLength = 8;
    private const int MaxPrefixBudget = MaxSlugLength - 4 - 1 - InstanceHashLength; // "tmp-" + "-" + hash12 => 47
    private const int MaxTruncatedPrefixLength = MaxPrefixBudget - 1 - PrefixHashLength; // 38

    [GeneratedRegex("[^a-z0-9_-]", RegexOptions.CultureInvariant)]
    private static partial Regex InvalidCharsRegex();

    [GeneratedRegex("-{2,}", RegexOptions.CultureInvariant)]
    private static partial Regex RepeatedHyphensRegex();

    public static string Generate(string? rawPrefix, string clientInstanceId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientInstanceId);

        string rawTrimmedLower = (rawPrefix ?? string.Empty).Trim().ToLowerInvariant();
        string sanitized = SanitizePrefix(rawTrimmedLower);
        string instanceHash12 = ComputeSha256HexPrefix(clientInstanceId, InstanceHashLength);

        if (sanitized.Length <= MaxPrefixBudget)
        {
            return $"{ServiceBrokerClientDefaults.TemporaryEndpointPrefix}{sanitized}-{instanceHash12}";
        }

        string prefixHash8 = ComputeSha256HexPrefix(rawTrimmedLower, PrefixHashLength);
        string truncated = sanitized[..MaxTruncatedPrefixLength].TrimEnd('-', '_');
        if (truncated.Length == 0)
        {
            truncated = FallbackPrefix;
        }

        return $"{ServiceBrokerClientDefaults.TemporaryEndpointPrefix}{truncated}-{prefixHash8}-{instanceHash12}";
    }

    internal static bool HasTemporaryPrefix(string endpointName) =>
        !string.IsNullOrWhiteSpace(endpointName)
        && endpointName.StartsWith(ServiceBrokerClientDefaults.TemporaryEndpointPrefix, StringComparison.OrdinalIgnoreCase);

    internal static string SanitizePrefix(string rawTrimmedLower)
    {
        if (string.IsNullOrEmpty(rawTrimmedLower))
        {
            return FallbackPrefix;
        }

        string sanitized = InvalidCharsRegex().Replace(rawTrimmedLower, "-");
        sanitized = RepeatedHyphensRegex().Replace(sanitized, "-");
        sanitized = sanitized.Trim('-', '_');

        while (sanitized.StartsWith("tmp-", StringComparison.Ordinal)
               || sanitized.StartsWith("tmp_", StringComparison.Ordinal))
        {
            sanitized = sanitized[4..].TrimStart('-', '_');
        }

        sanitized = sanitized.Trim('-', '_');
        return sanitized.Length == 0 ? FallbackPrefix : sanitized;
    }

    private static string ComputeSha256HexPrefix(string value, int hexLength)
    {
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(value));
        return Convert.ToHexStringLower(hash)[..hexLength];
    }
}
