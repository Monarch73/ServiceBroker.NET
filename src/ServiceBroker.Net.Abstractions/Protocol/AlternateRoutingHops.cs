using System.Globalization;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Shared helper for advancing, validating, and propagating the <see cref="ServiceBrokerHeaders.AlternateHops"/>
/// counter used to break direct and multi-hop alternate-routing loops.
/// </summary>
public static class AlternateRoutingHops
{
    /// <summary>Default maximum number of alternate-endpoint routings allowed for a message chain.</summary>
    public const int DefaultMaxHops = 3;

    /// <summary>Minimum configurable value for maximum alternate-endpoint routings.</summary>
    public const int MinMaxHops = 1;

    /// <summary>Maximum configurable value for maximum alternate-endpoint routings.</summary>
    public const int MaxAllowedHops = 100;

    /// <summary>
    /// Attempts to advance the alternate-routing hop counter in <paramref name="headers"/> without exceeding
    /// <paramref name="maxHops"/>. Fails closed on corrupt/unparseable hop values and on legacy envelopes that
    /// carry <see cref="ServiceBrokerHeaders.AlternateReason"/> without a hop counter.
    /// </summary>
    /// <param name="headers">Envelope headers of the message being evaluated for alternate routing.</param>
    /// <param name="maxHops">Maximum permitted alternate-routing hops (must be at least <see cref="MinMaxHops"/>).</param>
    /// <param name="nextHopCount">
    /// The hop count to stamp when returning <see langword="true"/>, or the observed/capped count when returning <see langword="false"/>.
    /// </param>
    /// <returns><see langword="true"/> if alternate routing is allowed; <see langword="false"/> if the loop limit is reached.</returns>
    public static bool TryAdvance(
        IReadOnlyDictionary<string, string>? headers,
        int maxHops,
        out int nextHopCount)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxHops, MinMaxHops);

        if (TryGetHeaderIgnoreCase(headers, ServiceBrokerHeaders.AlternateHops, out string? rawHops))
        {
            if (!int.TryParse(rawHops.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out int current))
            {
                nextHopCount = maxHops;
                return false;
            }

            if (current >= maxHops)
            {
                nextHopCount = current;
                return false;
            }

            nextHopCount = current + 1;
            return true;
        }

        if (TryGetHeaderIgnoreCase(headers, ServiceBrokerHeaders.AlternateReason, out _))
        {
            // Legacy or synthetic envelope already alternate-stamped without a hop counter: fail closed.
            nextHopCount = maxHops;
            return false;
        }

        nextHopCount = 1;
        return true;
    }

    /// <summary>
    /// Extracts the <see cref="ServiceBrokerHeaders.AlternateHops"/> value that should be propagated onto outgoing
    /// messages created while consuming an envelope with <paramref name="headers"/>. Returns <see langword="null"/>
    /// for normal message chains that have never been alternate-routed.
    /// </summary>
    /// <param name="headers">Headers of the incoming consumed message.</param>
    /// <returns>The normalized hop count string (or raw corrupt token to fail closed), or <see langword="null"/>.</returns>
    public static string? ExtractPropagatedHops(IReadOnlyDictionary<string, string>? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }

        if (TryGetHeaderIgnoreCase(headers, ServiceBrokerHeaders.AlternateHops, out string? rawHops)
            && !string.IsNullOrWhiteSpace(rawHops))
        {
            string trimmed = rawHops.Trim();
            if (int.TryParse(trimmed, NumberStyles.None, CultureInfo.InvariantCulture, out int hops))
            {
                return hops > 0 ? hops.ToString(CultureInfo.InvariantCulture) : null;
            }

            return trimmed;
        }

        if (TryGetHeaderIgnoreCase(headers, ServiceBrokerHeaders.AlternateReason, out _))
        {
            return "1";
        }

        return null;
    }

    /// <summary>
    /// Combines alternate-routing hop counts across a batch of consumed messages, keeping the highest integer count
    /// or immediately returning any corrupt non-integer token so downstream routing fails closed.
    /// </summary>
    /// <param name="itemHeaders">Header dictionaries of all items in the consumed batch.</param>
    /// <returns>The combined hop count string to propagate, or <see langword="null"/> if no item carried one.</returns>
    public static string? CombineBatchHops(IEnumerable<IReadOnlyDictionary<string, string>> itemHeaders)
    {
        ArgumentNullException.ThrowIfNull(itemHeaders);

        int maxHops = 0;
        foreach (IReadOnlyDictionary<string, string> headers in itemHeaders)
        {
            string? value = ExtractPropagatedHops(headers);
            if (value is null)
            {
                continue;
            }

            if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int parsed))
            {
                return value;
            }

            if (parsed > maxHops)
            {
                maxHops = parsed;
            }
        }

        return maxHops > 0 ? maxHops.ToString(CultureInfo.InvariantCulture) : null;
    }

    private static bool TryGetHeaderIgnoreCase(
        IReadOnlyDictionary<string, string>? headers,
        string key,
        out string value)
    {
        if (headers is null || headers.Count == 0)
        {
            value = string.Empty;
            return false;
        }

        if (headers.TryGetValue(key, out string? direct) && direct is not null)
        {
            value = direct;
            return true;
        }

        foreach (KeyValuePair<string, string> entry in headers)
        {
            if (string.Equals(entry.Key, key, StringComparison.OrdinalIgnoreCase) && entry.Value is not null)
            {
                value = entry.Value;
                return true;
            }
        }

        value = string.Empty;
        return false;
    }
}
