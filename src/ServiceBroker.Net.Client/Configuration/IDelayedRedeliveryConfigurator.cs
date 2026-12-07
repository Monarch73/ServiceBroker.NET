namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Fluent configurator for Tier 2 durable delayed redelivery via SQL Server <c>BEGIN CONVERSATION TIMER</c> (<c>FR-037</c>, <c>SPEC-06</c>).
/// </summary>
public interface IDelayedRedeliveryConfigurator
{
    /// <summary>Disables delayed redelivery.</summary>
    IDelayedRedeliveryConfigurator None();

    /// <summary>Schedules delayed redeliveries using an explicit ordered sequence of delays (minimum 1 second each).</summary>
    IDelayedRedeliveryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals);

    /// <summary>Schedules delayed redeliveries using exponential backoff (minimum 1 second each).</summary>
    IDelayedRedeliveryConfigurator Exponential(
        int retryLimit,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        bool useJitter = true);

    /// <summary>Restricts delayed redelivery to exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>).</summary>
    IDelayedRedeliveryConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception;

    /// <summary>Excludes exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>) from delayed redelivery.</summary>
    IDelayedRedeliveryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
}
