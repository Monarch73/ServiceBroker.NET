namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Immutable compiled kill switch policy definition for a receive endpoint.
/// </summary>
internal sealed class KillSwitchPolicyDefinition
{
    public static readonly KillSwitchPolicyDefinition Disabled = new(
        isEnabled: false,
        activationThreshold: ServiceBrokerClientDefaults.DefaultKillSwitchActivationThreshold,
        tripThreshold: ServiceBrokerClientDefaults.DefaultKillSwitchTripThreshold,
        restartTimeout: ServiceBrokerClientDefaults.DefaultKillSwitchRestartTimeout,
        trackingPeriod: ServiceBrokerClientDefaults.DefaultKillSwitchTrackingPeriod,
        handleRules: [],
        ignoreRules: []);

    public KillSwitchPolicyDefinition(
        bool isEnabled,
        int activationThreshold,
        double tripThreshold,
        TimeSpan restartTimeout,
        TimeSpan trackingPeriod,
        IReadOnlyList<ExceptionFilterRule> handleRules,
        IReadOnlyList<ExceptionFilterRule> ignoreRules)
    {
        IsEnabled = isEnabled;
        ActivationThreshold = activationThreshold;
        TripThreshold = tripThreshold;
        RestartTimeout = restartTimeout;
        TrackingPeriod = trackingPeriod;
        HandleRules = handleRules;
        IgnoreRules = ignoreRules;
    }

    public bool IsEnabled { get; }
    public int ActivationThreshold { get; }
    public double TripThreshold { get; }
    public TimeSpan RestartTimeout { get; }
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
