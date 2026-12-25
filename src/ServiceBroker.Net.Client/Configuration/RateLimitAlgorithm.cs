namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Supported deterministic rate-limiting algorithms for receive endpoints.
/// </summary>
public enum RateLimitAlgorithm
{
    /// <summary>Fixed time-window counter resetting at each window boundary.</summary>
    FixedWindow = 0,

    /// <summary>Sliding time-window counter partitioned across multiple sub-window segments.</summary>
    SlidingWindow = 1,

    /// <summary>Token bucket allowing bursts up to the bucket capacity with periodic replenishment.</summary>
    TokenBucket = 2,
}
