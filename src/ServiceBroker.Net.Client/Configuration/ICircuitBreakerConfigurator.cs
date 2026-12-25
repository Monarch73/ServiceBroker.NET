namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Fluent configurator for per-endpoint circuit breaker behavior that fast-fails deliveries via
/// <see cref="Exceptions.CircuitBreakerOpenException"/> when consumer failure ratios exceed the configured threshold.
/// </summary>
public interface ICircuitBreakerConfigurator
{
    /// <summary>Gets or sets the minimum number of completed deliveries required before the circuit breaker can open (default 5).</summary>
    int ActiveThreshold { get; set; }

    /// <summary>Gets or sets the tracked failure ratio threshold in <c>(0.0, 1.0]</c> that opens the circuit breaker (default 0.15).</summary>
    double TripThreshold { get; set; }

    /// <summary>Gets or sets the duration the circuit breaker stays open before allowing a single half-open probe (default 1 minute).</summary>
    TimeSpan ResetInterval { get; set; }

    /// <summary>Gets or sets the sliding tracking window over which success and failure ratios are evaluated (default 1 minute).</summary>
    TimeSpan TrackingPeriod { get; set; }

    /// <summary>Disables the circuit breaker (overriding any global circuit breaker policy).</summary>
    /// <returns>The updated configurator.</returns>
    ICircuitBreakerConfigurator None();

    /// <summary>Restricts circuit breaker failure tracking to exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>).</summary>
    /// <typeparam name="TException">The exception type to track.</typeparam>
    /// <param name="predicate">An optional predicate filtering matching exceptions.</param>
    /// <returns>The updated configurator.</returns>
    ICircuitBreakerConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception;

    /// <summary>Excludes exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>) from opening the circuit breaker.</summary>
    /// <typeparam name="TException">The exception type to ignore.</typeparam>
    /// <param name="predicate">An optional predicate filtering ignored exceptions.</param>
    /// <returns>The updated configurator.</returns>
    ICircuitBreakerConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
}
