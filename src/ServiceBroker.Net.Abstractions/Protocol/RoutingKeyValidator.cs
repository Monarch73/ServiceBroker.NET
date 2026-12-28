using System.Buffers;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Validates and normalizes dot-delimited routing keys, topic wildcard patterns, and header filters.
/// </summary>
public static class RoutingKeyValidator
{
    /// <summary>Maximum allowed length in characters of a routing key or routing key pattern.</summary>
    public const int MaxRoutingKeyLength = 255;

    /// <summary>Maximum allowed number of dot-delimited segments in a routing key or routing key pattern.</summary>
    public const int MaxRoutingKeySegments = 64;

    /// <summary>Maximum allowed number of header filters per binding.</summary>
    public const int MaxHeaderFilterCount = 32;

    /// <summary>Maximum allowed length in characters of a header filter key.</summary>
    public const int MaxHeaderFilterKeyLength = SystemTextJsonMessageSerializer.MaxHeaderKeyLength;

    /// <summary>Maximum allowed length in characters of a header filter value.</summary>
    public const int MaxHeaderFilterValueLength = SystemTextJsonMessageSerializer.DefaultMaxHeaderValueLength;

    internal const char SegmentSeparator = '.';
    internal const string SingleSegmentWildcard = "*";
    internal const string MultiSegmentWildcard = "#";

    private const string RoutingKeyDescription = "Routing key";
    private const string PatternDescription = "Routing key pattern";

    private static readonly SearchValues<char> LiteralCharacters =
        SearchValues.Create("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-");

    /// <summary>
    /// Validates an optional routing key, treating <see langword="null"/> and the empty string as absent.
    /// </summary>
    /// <param name="routingKey">The optional routing key.</param>
    /// <returns><see langword="null"/> when absent; otherwise the validated <paramref name="routingKey"/> unchanged.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="routingKey"/> is present but invalid.</exception>
    public static string? ValidateOptionalRoutingKey(string? routingKey) =>
        string.IsNullOrEmpty(routingKey) ? null : ValidateRoutingKey(routingKey);

    /// <summary>
    /// Validates a published routing key: dot-delimited, non-empty segments of ASCII letters, digits, <c>_</c>, or <c>-</c>,
    /// without wildcards.
    /// </summary>
    /// <param name="routingKey">The routing key to validate.</param>
    /// <returns>The validated <paramref name="routingKey"/> unchanged.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="routingKey"/> is invalid.</exception>
    public static string ValidateRoutingKey(string routingKey)
    {
        ValidateLengthAndSegmentCount(routingKey, RoutingKeyDescription);

        ReadOnlySpan<char> key = routingKey;
        foreach (Range segment in key.Split(SegmentSeparator))
        {
            ValidateLiteralSegment(key[segment], RoutingKeyDescription);
        }

        return routingKey;
    }

    /// <summary>
    /// Validates a topic pattern whose segments are literals, <c>*</c> (exactly one segment), or <c>#</c> (zero or more
    /// segments), and collapses consecutive <c>#</c> segments.
    /// </summary>
    /// <param name="pattern">The routing key pattern to validate.</param>
    /// <returns>The normalized pattern.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="pattern"/> is invalid.</exception>
    public static string ValidateAndNormalizePattern(string pattern)
    {
        ValidateLengthAndSegmentCount(pattern, PatternDescription);

        string[] segments = pattern.Split(SegmentSeparator);
        var normalized = new List<string>(segments.Length);
        foreach (string segment in segments)
        {
            if (segment is MultiSegmentWildcard)
            {
                if (normalized is [.., MultiSegmentWildcard])
                {
                    continue;
                }
            }
            else if (segment is not SingleSegmentWildcard)
            {
                ValidateLiteralSegment(segment, PatternDescription);
            }

            normalized.Add(segment);
        }

        return normalized.Count == segments.Length ? pattern : string.Join(SegmentSeparator, normalized);
    }

    /// <summary>
    /// Validates exact-value header filters and copies them into a read-only dictionary with case-insensitive keys.
    /// Filter keys may contain only printable ASCII characters. Filters on reserved <c>sb-*</c> system headers are allowed because filters only read message headers.
    /// </summary>
    /// <param name="headerFilters">The optional header filters.</param>
    /// <returns>The normalized filters, or <see langword="null"/> when there are none.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when a filter is invalid or two filters conflict.</exception>
    public static IReadOnlyDictionary<string, string>? ValidateAndNormalizeHeaderFilters(
        IEnumerable<KeyValuePair<string, string>>? headerFilters)
    {
        if (headerFilters is null)
        {
            return null;
        }

        var normalized = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach ((string key, string value) in headerFilters)
        {
            ValidateHeaderFilter(key, value);

            if (!normalized.TryAdd(key, value)
                && !string.Equals(normalized[key], value, StringComparison.Ordinal))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Header filter '{key}' is declared more than once with conflicting values (header keys are case-insensitive).");
            }

            if (normalized.Count > MaxHeaderFilterCount)
            {
                throw new ServiceBrokerConfigurationException(
                    $"A subscription binding cannot declare more than {MaxHeaderFilterCount} header filters.");
            }
        }

        return normalized.Count == 0 ? null : normalized.AsReadOnly();
    }

    private static void ValidateLengthAndSegmentCount(string value, string description)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ServiceBrokerConfigurationException($"{description} cannot be null, empty, or whitespace.");
        }

        if (value.Length > MaxRoutingKeyLength)
        {
            throw new ServiceBrokerConfigurationException(
                $"{description} length ({value.Length}) exceeds the maximum of {MaxRoutingKeyLength} characters.");
        }

        int segmentCount = value.AsSpan().Count(SegmentSeparator) + 1;
        if (segmentCount > MaxRoutingKeySegments)
        {
            throw new ServiceBrokerConfigurationException(
                $"{description} has {segmentCount} segments, exceeding the maximum of {MaxRoutingKeySegments}.");
        }
    }

    private static void ValidateLiteralSegment(ReadOnlySpan<char> segment, string description)
    {
        if (segment.IsEmpty)
        {
            throw new ServiceBrokerConfigurationException(
                $"{description} contains an empty segment. Leading, trailing, and consecutive dots are not allowed.");
        }

        int invalidIndex = segment.IndexOfAnyExcept(LiteralCharacters);
        if (invalidIndex < 0)
        {
            return;
        }

        // Report the code point instead of echoing the raw value, which may contain control characters.
        char invalid = segment[invalidIndex];
        throw new ServiceBrokerConfigurationException(
            invalid is '*' or '#'
                ? $"{description} contains an invalid '{invalid}' wildcard. Wildcards are only allowed in patterns, as a whole segment."
                : $"{description} contains the invalid character U+{(int)invalid:X4}. Segments may contain only ASCII letters, digits, '_', or '-'.");
    }

    private static void ValidateHeaderFilter(string key, string value)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw new ServiceBrokerConfigurationException("Header filter keys must be non-empty.");
        }

        if (key.Length > MaxHeaderFilterKeyLength)
        {
            throw new ServiceBrokerConfigurationException(
                $"Header filter key length ({key.Length}) exceeds the maximum of {MaxHeaderFilterKeyLength} characters.");
        }

        // SQL Server and .NET fold the case of other characters differently, so both could route a message differently.
        if (key.AsSpan().ContainsAnyExceptInRange(' ', '~'))
        {
            throw new ServiceBrokerConfigurationException("Header filter keys may contain only printable ASCII characters.");
        }

        if (value is null)
        {
            throw new ServiceBrokerConfigurationException($"Header filter '{key}' cannot have a null value.");
        }

        if (value.Length > MaxHeaderFilterValueLength)
        {
            throw new ServiceBrokerConfigurationException(
                $"Header filter '{key}' value length ({value.Length}) exceeds the maximum of {MaxHeaderFilterValueLength} characters.");
        }
    }
}
