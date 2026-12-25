using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class CircuitBreakerConfigurator : ICircuitBreakerConfigurator
{
    private readonly List<ExceptionFilterRule> _handleRules = [];
    private readonly List<ExceptionFilterRule> _ignoreRules = [];
    private bool _enabled = true;

    public int ActiveThreshold
    {
        get;
        set
        {
            if (value < 1)
            {
                throw new ServiceBrokerConfigurationException("Circuit breaker ActiveThreshold must be >= 1.");
            }

            field = value;
        }
    } = ServiceBrokerClientDefaults.DefaultCircuitBreakerActiveThreshold;

    public double TripThreshold
    {
        get;
        set
        {
            if (!double.IsFinite(value) || value <= 0.0 || value > 1.0)
            {
                throw new ServiceBrokerConfigurationException("Circuit breaker TripThreshold must be a finite value in (0.0, 1.0].");
            }

            field = value;
        }
    } = ServiceBrokerClientDefaults.DefaultCircuitBreakerTripThreshold;

    public TimeSpan ResetInterval
    {
        get;
        set
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ServiceBrokerConfigurationException("Circuit breaker ResetInterval must be greater than zero.");
            }

            field = value;
        }
    } = ServiceBrokerClientDefaults.DefaultCircuitBreakerResetInterval;

    public TimeSpan TrackingPeriod
    {
        get;
        set
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ServiceBrokerConfigurationException("Circuit breaker TrackingPeriod must be greater than zero.");
            }

            field = value;
        }
    } = ServiceBrokerClientDefaults.DefaultCircuitBreakerTrackingPeriod;

    public ICircuitBreakerConfigurator None()
    {
        _enabled = false;
        return this;
    }

    public ICircuitBreakerConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        _handleRules.Add(ExceptionFilterMatcher.CreateRule(predicate));
        return this;
    }

    public ICircuitBreakerConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        _ignoreRules.Add(ExceptionFilterMatcher.CreateRule(predicate));
        return this;
    }

    public CircuitBreakerPolicyDefinition Build() =>
        _enabled
            ? new CircuitBreakerPolicyDefinition(
                isEnabled: true,
                ActiveThreshold,
                TripThreshold,
                ResetInterval,
                TrackingPeriod,
                _handleRules.ToArray(),
                _ignoreRules.ToArray())
            : CircuitBreakerPolicyDefinition.Disabled;
}
