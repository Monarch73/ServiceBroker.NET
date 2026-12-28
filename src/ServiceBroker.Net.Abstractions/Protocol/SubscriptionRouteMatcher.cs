namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Evaluates topic patterns and header filters against published messages. Routing keys and header values are
/// case-sensitive; header keys are case-insensitive. Matching is iterative and bounded, and uses no regular expressions.
/// </summary>
public static class SubscriptionRouteMatcher
{
    /// <summary>
    /// Determines whether a routing key matches a topic pattern, where <c>*</c> matches exactly one segment and
    /// <c>#</c> matches zero or more segments.
    /// </summary>
    /// <param name="normalizedPattern">Pattern returned by <see cref="RoutingKeyValidator.ValidateAndNormalizePattern"/>; <see langword="null"/> matches everything.</param>
    /// <param name="routingKey">The published routing key; <see langword="null"/> or empty has zero segments.</param>
    /// <returns><see langword="true"/> when the routing key matches; otherwise <see langword="false"/>.</returns>
    public static bool IsTopicMatch(string? normalizedPattern, string? routingKey) =>
        normalizedPattern is null
        || IsTopicMatch(normalizedPattern.Split(RoutingKeyValidator.SegmentSeparator), routingKey);

    /// <summary>
    /// Determines whether message headers satisfy the given exact-value header filters.
    /// </summary>
    /// <param name="filters">The header filters; <see langword="null"/> or empty matches everything.</param>
    /// <param name="matchMode">Whether all filters or at least one filter must match.</param>
    /// <param name="headers">The message headers; dictionaries with case-sensitive keys are supported.</param>
    /// <returns><see langword="true"/> when the headers match; otherwise <see langword="false"/>.</returns>
    public static bool IsHeaderMatch(
        IReadOnlyDictionary<string, string>? filters,
        HeaderMatchMode matchMode,
        IReadOnlyDictionary<string, string>? headers) =>
        filters is null || IsHeaderMatch([.. filters], matchMode, headers);

    /// <summary>
    /// Determines whether a message satisfies both the topic pattern and the header filters of a binding.
    /// The message type is not evaluated.
    /// </summary>
    /// <param name="binding">The subscription binding.</param>
    /// <param name="routingKey">The effective routing key of the message.</param>
    /// <param name="headers">The message headers.</param>
    /// <returns><see langword="true"/> when the binding matches; otherwise <see langword="false"/>.</returns>
    public static bool IsMatch(
        SubscriptionBinding binding,
        string? routingKey,
        IReadOnlyDictionary<string, string>? headers)
    {
        ArgumentNullException.ThrowIfNull(binding);

        return (binding.RoutingKeyPattern is null || IsTopicMatch(binding.PatternSegments, routingKey))
            && IsHeaderMatch(binding.HeaderFilterEntries, binding.HeaderMatchMode, headers);
    }

    /// <summary>
    /// Resolves the routing key of a message from the first non-empty source: the explicit value,
    /// <see cref="MessageEnvelope.RoutingKey"/>, then the <see cref="ServiceBrokerHeaders.RoutingKey"/> header.
    /// </summary>
    /// <param name="explicitRoutingKey">The routing key supplied outside the envelope.</param>
    /// <param name="envelope">The message envelope.</param>
    /// <returns>The effective routing key, or <see langword="null"/> when none is present.</returns>
    public static string? ResolveEffectiveRoutingKey(string? explicitRoutingKey, MessageEnvelope? envelope)
    {
        if (!string.IsNullOrEmpty(explicitRoutingKey))
        {
            return explicitRoutingKey;
        }

        if (!string.IsNullOrEmpty(envelope?.RoutingKey))
        {
            return envelope.RoutingKey;
        }

        return envelope?.Headers is { } headers
            && TryGetHeader(headers, ServiceBrokerHeaders.RoutingKey, out string? headerValue)
            && !string.IsNullOrEmpty(headerValue)
                ? headerValue
                : null;
    }

    /// <summary>
    /// Matches pre-split pattern segments without allocating. On a mismatch only the most recent <c>#</c> is extended,
    /// which bounds the work to pattern segments times key segments.
    /// </summary>
    internal static bool IsTopicMatch(ReadOnlySpan<string> patternSegments, string? routingKey)
    {
        if (string.IsNullOrEmpty(routingKey))
        {
            return !patternSegments.ContainsAnyExcept(RoutingKeyValidator.MultiSegmentWildcard);
        }

        // One extra range makes an oversized key detectable.
        Span<Range> keyRanges = stackalloc Range[RoutingKeyValidator.MaxRoutingKeySegments + 1];
        ReadOnlySpan<char> key = routingKey;
        int keyCount = key.Split(keyRanges, RoutingKeyValidator.SegmentSeparator);
        if (keyCount > RoutingKeyValidator.MaxRoutingKeySegments)
        {
            return false;
        }

        int p = 0;
        int k = 0;
        int hashP = -1;
        int hashK = -1;
        while (k < keyCount)
        {
            string? segment = p < patternSegments.Length ? patternSegments[p] : null;
            if (segment is RoutingKeyValidator.MultiSegmentWildcard)
            {
                hashP = p++;
                hashK = k;
            }
            else if (segment is RoutingKeyValidator.SingleSegmentWildcard
                || (segment is not null && key[keyRanges[k]].SequenceEqual(segment)))
            {
                p++;
                k++;
            }
            else if (hashP >= 0)
            {
                p = hashP + 1;
                k = ++hashK;
            }
            else
            {
                return false;
            }
        }

        while (p < patternSegments.Length && patternSegments[p] is RoutingKeyValidator.MultiSegmentWildcard)
        {
            p++;
        }

        return p == patternSegments.Length;
    }

    private static bool IsHeaderMatch(
        ReadOnlySpan<KeyValuePair<string, string>> filters,
        HeaderMatchMode matchMode,
        IReadOnlyDictionary<string, string>? headers)
    {
        if (filters.IsEmpty)
        {
            return true;
        }

        if (headers is null or { Count: 0 })
        {
            return false;
        }

        // "Any" is decided by the first matching filter, "All" by the first filter that does not match.
        bool decisiveResult = matchMode == HeaderMatchMode.Any;
        foreach ((string key, string expected) in filters)
        {
            bool isMatch = TryGetHeader(headers, key, out string? actual)
                && string.Equals(actual, expected, StringComparison.Ordinal);
            if (isMatch == decisiveResult)
            {
                return decisiveResult;
            }
        }

        return !decisiveResult;
    }

    internal static bool TryGetHeader(IReadOnlyDictionary<string, string> headers, string key, out string? value)
    {
        if (headers.TryGetValue(key, out value))
        {
            return true;
        }

        if (headers is Dictionary<string, string> dictionary
            && ReferenceEquals(dictionary.Comparer, StringComparer.OrdinalIgnoreCase))
        {
            return false;
        }

        // The dictionary may use case-sensitive keys, so a failed lookup is not conclusive.
        foreach ((string headerKey, string headerValue) in headers)
        {
            if (string.Equals(headerKey, key, StringComparison.OrdinalIgnoreCase))
            {
                value = headerValue;
                return true;
            }
        }

        return false;
    }
}
