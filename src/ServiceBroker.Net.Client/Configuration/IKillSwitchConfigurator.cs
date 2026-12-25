namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Fluent configurator for endpoint kill switch behavior that pauses gRPC credit flow when consumer failure ratios spike.
/// </summary>
public interface IKillSwitchConfigurator
{
    /// <summary>Disables the kill switch (overriding any global kill switch policy).</summary>
    /// <returns>The updated configurator.</returns>
    IKillSwitchConfigurator None();

    /// <summary>Sets the minimum number of completed deliveries required before the kill switch can trip.</summary>
    /// <param name="activationThreshold">The minimum delivery count (must be &gt;= 1).</param>
    /// <returns>The updated configurator.</returns>
    IKillSwitchConfigurator SetActivationThreshold(int activationThreshold);

    /// <summary>Sets the tracked failure ratio threshold in <c>(0.0, 1.0]</c> that trips the kill switch.</summary>
    /// <param name="tripThreshold">The failure ratio threshold (finite value in <c>(0.0, 1.0]</c>).</param>
    /// <returns>The updated configurator.</returns>
    IKillSwitchConfigurator SetTripThreshold(double tripThreshold);

    /// <summary>Sets the wait duration before a tripped kill switch transitions to half-open to send a single probe delivery.</summary>
    /// <param name="restartTimeout">The restart timeout duration (must be greater than zero).</param>
    /// <returns>The updated configurator.</returns>
    IKillSwitchConfigurator SetRestartTimeout(TimeSpan restartTimeout);

    /// <summary>Sets the sliding tracking window over which success and failure ratios are evaluated.</summary>
    /// <param name="trackingPeriod">The tracking window duration (must be greater than zero).</param>
    /// <returns>The updated configurator.</returns>
    IKillSwitchConfigurator SetTrackingPeriod(TimeSpan trackingPeriod);

    /// <summary>Restricts kill switch failure tracking to exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>).</summary>
    /// <typeparam name="TException">The exception type to track.</typeparam>
    /// <param name="predicate">An optional predicate filtering matching exceptions.</param>
    /// <returns>The updated configurator.</returns>
    IKillSwitchConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception;

    /// <summary>Excludes exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>) from tripping the kill switch.</summary>
    /// <typeparam name="TException">The exception type to ignore.</typeparam>
    /// <param name="predicate">An optional predicate filtering ignored exceptions.</param>
    /// <returns>The updated configurator.</returns>
    IKillSwitchConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
}
