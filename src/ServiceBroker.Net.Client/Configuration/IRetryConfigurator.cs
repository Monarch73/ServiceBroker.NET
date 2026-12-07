namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Fluent configurator for Tier 1 immediate in-process consumer retries (<c>FR-036</c>, <c>SPEC-06</c>, <c>SPEC-08</c>).
/// </summary>
public interface IRetryConfigurator
{
    /// <summary>Disables immediate retries (zero retry attempts).</summary>
    IRetryConfigurator None();

    /// <summary>Retries immediately with zero delay up to <paramref name="retryLimit"/> times.</summary>
    IRetryConfigurator Immediate(int retryLimit);

    /// <summary>Retries with a fixed <paramref name="interval"/> delay up to <paramref name="retryLimit"/> times.</summary>
    IRetryConfigurator Interval(int retryLimit, TimeSpan interval);

    /// <summary>Retries using an explicit ordered sequence of delay intervals.</summary>
    IRetryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals);

    /// <summary>Retries using exponential backoff bounded by <paramref name="minInterval"/> and <paramref name="maxInterval"/>.</summary>
    IRetryConfigurator Exponential(
        int retryLimit,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        TimeSpan? delta = null,
        bool useJitter = true);

    /// <summary>Restricts retries to exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>).</summary>
    IRetryConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception;

    /// <summary>Excludes exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>) from retries.</summary>
    IRetryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
}
