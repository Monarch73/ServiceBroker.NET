using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class KillSwitchConfigurator : IKillSwitchConfigurator
{
    private readonly List<ExceptionFilterRule> _handleRules = [];
    private readonly List<ExceptionFilterRule> _ignoreRules = [];
    private bool _enabled = true;
    private int _activationThreshold = ServiceBrokerClientDefaults.DefaultKillSwitchActivationThreshold;
    private double _tripThreshold = ServiceBrokerClientDefaults.DefaultKillSwitchTripThreshold;
    private TimeSpan _restartTimeout = ServiceBrokerClientDefaults.DefaultKillSwitchRestartTimeout;
    private TimeSpan _trackingPeriod = ServiceBrokerClientDefaults.DefaultKillSwitchTrackingPeriod;

    public IKillSwitchConfigurator None()
    {
        _enabled = false;
        return this;
    }

    public IKillSwitchConfigurator SetActivationThreshold(int activationThreshold)
    {
        if (activationThreshold < 1)
        {
            throw new ServiceBrokerConfigurationException("Kill switch activation threshold must be >= 1.");
        }

        _activationThreshold = activationThreshold;
        return this;
    }

    public IKillSwitchConfigurator SetTripThreshold(double tripThreshold)
    {
        if (!double.IsFinite(tripThreshold) || tripThreshold <= 0.0 || tripThreshold > 1.0)
        {
            throw new ServiceBrokerConfigurationException("Kill switch trip threshold must be a finite value in (0.0, 1.0].");
        }

        _tripThreshold = tripThreshold;
        return this;
    }

    public IKillSwitchConfigurator SetRestartTimeout(TimeSpan restartTimeout)
    {
        if (restartTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Kill switch restart timeout must be greater than zero.");
        }

        _restartTimeout = restartTimeout;
        return this;
    }

    public IKillSwitchConfigurator SetTrackingPeriod(TimeSpan trackingPeriod)
    {
        if (trackingPeriod <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Kill switch tracking period must be greater than zero.");
        }

        _trackingPeriod = trackingPeriod;
        return this;
    }

    public IKillSwitchConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        _handleRules.Add(ExceptionFilterMatcher.CreateRule(predicate));
        return this;
    }

    public IKillSwitchConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        _ignoreRules.Add(ExceptionFilterMatcher.CreateRule(predicate));
        return this;
    }

    public KillSwitchPolicyDefinition Build() =>
        _enabled
            ? new KillSwitchPolicyDefinition(
                isEnabled: true,
                _activationThreshold,
                _tripThreshold,
                _restartTimeout,
                _trackingPeriod,
                _handleRules.ToArray(),
                _ignoreRules.ToArray())
            : KillSwitchPolicyDefinition.Disabled;
}
