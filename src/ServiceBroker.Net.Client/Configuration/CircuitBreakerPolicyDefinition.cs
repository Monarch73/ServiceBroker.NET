namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Immutable compiled circuit breaker policy definition for a receive endpoint.
/// </summary>
internal sealed class CircuitBreakerPolicyDefinition
{
    public static readonly CircuitBreakerPolicyDefinition Disabled = new(
        isEnabled: false,
        activeThreshold: ServiceBrokerClientDefaults.DefaultCircuitBreakerActiveThreshold,
        tripThreshold: ServiceBrokerClientDefaults.DefaultCircuitBreakerTripThreshold,
        resetInterval: ServiceBrokerClientDefaults.DefaultCircuitBreakerResetInterval,
        trackingPeriod: ServiceBrokerClientDefaults.DefaultCircuitBreakerTrackingPeriod,
        handleRules: [],
        ignoreRules: []);

    public CircuitBreakerPolicyDefinition(
        bool isEnabled,
        int activeThreshold,
        double tripThreshold,
        TimeSpan resetInterval,
        TimeSpan trackingPeriod,
        IReadOnlyList<ExceptionFilterRule> handleRules,
        IReadOnlyList<ExceptionFilterRule> ignoreRules)
    {
        IsEnabled = isEnabled;
        ActiveThreshold = activeThreshold;
        TripThreshold = tripThreshold;
        ResetInterval = resetInterval;
        TrackingPeriod = trackingPeriod;
        HandleRules = handleRules;
        IgnoreRules = ignoreRules;
    }

    public bool IsEnabled { get; }
    public int ActiveThreshold { get; }
    public double TripThreshold { get; }
    public TimeSpan ResetInterval { get; }
    public TimeSpan TrackingPeriod { get; }
    public IReadOnlyList<ExceptionFilterRule> HandleRules { get; }
    public IReadOnlyList<ExceptionFilterRule> IgnoreRules { get; }

    public bool ShouldTrackFailure(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        if (!IsEnabled)
        {
            return false;
        }

        return ExceptionFilterMatcher.ShouldHandle(
            exception,
            HandleRules,
            IgnoreRules,
            excludeCircuitBreakerOpenByDefault: false);
    }
}
