namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Fluent configurator for per-endpoint delivery rate limiting.
/// </summary>
public interface IRateLimitConfigurator
{
    /// <summary>Disables rate limiting (overriding any global rate-limit policy).</summary>
    /// <returns>The updated configurator.</returns>
    IRateLimitConfigurator None();

    /// <summary>Configures a fixed-window rate limiter allowing up to <paramref name="permitLimit"/> deliveries per <paramref name="window"/>.</summary>
    /// <param name="permitLimit">The maximum permits granted per window (must be &gt;= 1).</param>
    /// <param name="window">The window duration (must be greater than zero).</param>
    /// <returns>The updated configurator.</returns>
    IRateLimitConfigurator FixedWindow(int permitLimit, TimeSpan window);

    /// <summary>Configures a sliding-window rate limiter allowing up to <paramref name="permitLimit"/> deliveries per <paramref name="window"/>.</summary>
    /// <param name="permitLimit">The maximum permits granted per window (must be &gt;= 1).</param>
    /// <param name="window">The window duration (must be greater than zero).</param>
    /// <param name="segmentsPerWindow">The number of sub-window segments (must be &gt;= 1, default 4).</param>
    /// <returns>The updated configurator.</returns>
    IRateLimitConfigurator SlidingWindow(
        int permitLimit,
        TimeSpan window,
        int segmentsPerWindow = ServiceBrokerClientDefaults.DefaultRateLimitSegmentsPerWindow);

    /// <summary>Configures a token-bucket rate limiter replenishing <paramref name="tokensPerPeriod"/> tokens every <paramref name="replenishmentPeriod"/> up to <paramref name="tokenLimit"/>.</summary>
    /// <param name="tokenLimit">The maximum token capacity (must be &gt;= 1).</param>
    /// <param name="tokensPerPeriod">The number of tokens added per replenishment period (must be &gt;= 1).</param>
    /// <param name="replenishmentPeriod">The interval between token replenishments (must be greater than zero).</param>
    /// <returns>The updated configurator.</returns>
    IRateLimitConfigurator TokenBucket(int tokenLimit, int tokensPerPeriod, TimeSpan replenishmentPeriod);
}
