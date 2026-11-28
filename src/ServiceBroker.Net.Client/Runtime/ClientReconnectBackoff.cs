namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Connection lifecycle state for a client receive endpoint's gRPC <c>ConsumeStream</c> (<c>SPEC-08</c> Section 7.2).
/// </summary>
internal enum EndpointStreamState
{
    Stopped = 0,
    Connected = 1,
    Reconnecting = 2,
}

/// <summary>
/// Computes jittered exponential backoff delays for gRPC broker outage reconnection (<c>FR-024</c>, <c>NFR-003</c>).
/// </summary>
internal static class ClientReconnectBackoff
{
    /// <summary>
    /// Computes the next jittered exponential backoff delay bounded within <paramref name="minDelay"/> .. <paramref name="maxDelay"/>.
    /// </summary>
    /// <param name="attempt">Zero-based consecutive reconnect attempt index.</param>
    /// <param name="minDelay">Minimum delay floor (default 500 ms).</param>
    /// <param name="maxDelay">Maximum delay ceiling (default 30 s).</param>
    /// <param name="randomSample">Optional deterministic sample in <c>[0.0, 1.0]</c> for unit testing.</param>
    /// <returns>The computed backoff delay.</returns>
    public static TimeSpan ComputeDelay(
        int attempt,
        TimeSpan minDelay,
        TimeSpan maxDelay,
        double? randomSample = null)
    {
        double sample = Math.Clamp(randomSample ?? Random.Shared.NextDouble(), 0.0, 1.0);
        double minMs = Math.Max(1.0, minDelay.TotalMilliseconds);
        double maxMs = Math.Max(minMs, maxDelay.TotalMilliseconds);
        int clampedAttempt = Math.Clamp(attempt, 0, 20);
        double ceilingMs = Math.Min(maxMs, minMs * Math.Pow(2.0, clampedAttempt));
        double jitteredMs = minMs + (sample * Math.Max(0.0, ceilingMs - minMs));
        return TimeSpan.FromMilliseconds(jitteredMs);
    }
}
