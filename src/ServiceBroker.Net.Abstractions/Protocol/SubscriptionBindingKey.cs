using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Computes the deterministic key that identifies a subscription binding within one endpoint and message type.
/// </summary>
public static class SubscriptionBindingKey
{
    /// <summary>Binding key of an unfiltered (catch-all) binding.</summary>
    public const string Unfiltered = "";

    /// <summary>Maximum length in characters of a binding key (a SHA-256 hex digest).</summary>
    public const int MaxLength = 64;

    private const string MatchAllToken = "all";
    private const string MatchAnyToken = "any";

    /// <summary>
    /// Computes the binding key for already normalized filters. The result is persisted, so the canonical form must stay stable.
    /// </summary>
    /// <param name="normalizedRoutingKeyPattern">Pattern returned by <see cref="RoutingKeyValidator.ValidateAndNormalizePattern"/>, or <see langword="null"/>.</param>
    /// <param name="normalizedHeaderFilters">Filters returned by <see cref="RoutingKeyValidator.ValidateAndNormalizeHeaderFilters"/>, or <see langword="null"/>.</param>
    /// <param name="headerMatchMode">How the header filters are combined; ignored without header filters.</param>
    /// <returns><see cref="Unfiltered"/> when there is no filter; otherwise a 64-character lowercase SHA-256 hex digest.</returns>
    public static string Compute(
        string? normalizedRoutingKeyPattern,
        IReadOnlyDictionary<string, string>? normalizedHeaderFilters,
        HeaderMatchMode headerMatchMode = HeaderMatchMode.All)
    {
        if (normalizedRoutingKeyPattern is null && normalizedHeaderFilters is null or { Count: 0 })
        {
            return Unfiltered;
        }

        // The match mode has no meaning without header filters, so it must not split otherwise identical bindings.
        bool matchAny = headerMatchMode == HeaderMatchMode.Any && normalizedHeaderFilters is { Count: > 0 };

        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        AppendLengthPrefixed(hash, normalizedRoutingKeyPattern ?? string.Empty);
        AppendLengthPrefixed(hash, matchAny ? MatchAnyToken : MatchAllToken);

        IEnumerable<(string Key, string Value)> canonicalFilters = (normalizedHeaderFilters ?? new Dictionary<string, string>())
            .Select(static filter => (Key: filter.Key.ToLowerInvariant(), filter.Value))
            .OrderBy(static filter => filter.Key, StringComparer.Ordinal);
        foreach ((string key, string value) in canonicalFilters)
        {
            AppendLengthPrefixed(hash, key);
            AppendLengthPrefixed(hash, value);
        }

        return Convert.ToHexStringLower(hash.GetHashAndReset());
    }

    private static void AppendLengthPrefixed(IncrementalHash hash, string value)
    {
        byte[] utf8 = Encoding.UTF8.GetBytes(value);
        Span<byte> length = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32BigEndian(length, utf8.Length);
        hash.AppendData(length);
        hash.AppendData(utf8);
    }
}
