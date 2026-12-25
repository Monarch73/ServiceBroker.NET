using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class RateLimitConfigurator : IRateLimitConfigurator
{
    private bool _enabled;
    private RateLimitAlgorithm _algorithm = RateLimitAlgorithm.SlidingWindow;
    private int _permitLimit;
    private TimeSpan _window;
    private int _segmentsPerWindow = ServiceBrokerClientDefaults.DefaultRateLimitSegmentsPerWindow;
    private int _tokensPerPeriod;

    public IRateLimitConfigurator None()
    {
        _enabled = false;
        return this;
    }

    public IRateLimitConfigurator FixedWindow(int permitLimit, TimeSpan window)
    {
        if (permitLimit < 1)
        {
            throw new ServiceBrokerConfigurationException("Rate limit permitLimit must be >= 1.");
        }

        if (window <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Rate limit window must be greater than zero.");
        }

        _enabled = true;
        _algorithm = RateLimitAlgorithm.FixedWindow;
        _permitLimit = permitLimit;
        _window = window;
        _segmentsPerWindow = 1;
        _tokensPerPeriod = permitLimit;
        return this;
    }

    public IRateLimitConfigurator SlidingWindow(
        int permitLimit,
        TimeSpan window,
        int segmentsPerWindow = ServiceBrokerClientDefaults.DefaultRateLimitSegmentsPerWindow)
    {
        if (permitLimit < 1)
        {
            throw new ServiceBrokerConfigurationException("Rate limit permitLimit must be >= 1.");
        }

        if (window <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Rate limit window must be greater than zero.");
        }

        if (segmentsPerWindow < 1)
        {
            throw new ServiceBrokerConfigurationException("Rate limit segmentsPerWindow must be >= 1.");
        }

        _enabled = true;
        _algorithm = RateLimitAlgorithm.SlidingWindow;
        _permitLimit = permitLimit;
        _window = window;
        _segmentsPerWindow = segmentsPerWindow;
        _tokensPerPeriod = permitLimit;
        return this;
    }

    public IRateLimitConfigurator TokenBucket(int tokenLimit, int tokensPerPeriod, TimeSpan replenishmentPeriod)
    {
        if (tokenLimit < 1)
        {
            throw new ServiceBrokerConfigurationException("Rate limit tokenLimit must be >= 1.");
        }

        if (tokensPerPeriod < 1)
        {
            throw new ServiceBrokerConfigurationException("Rate limit tokensPerPeriod must be >= 1.");
        }

        if (replenishmentPeriod <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Rate limit replenishmentPeriod must be greater than zero.");
        }

        _enabled = true;
        _algorithm = RateLimitAlgorithm.TokenBucket;
        _permitLimit = tokenLimit;
        _window = replenishmentPeriod;
        _segmentsPerWindow = 1;
        _tokensPerPeriod = tokensPerPeriod;
        return this;
    }

    public RateLimitPolicyDefinition Build() =>
        _enabled
            ? new RateLimitPolicyDefinition(
                isEnabled: true,
                _algorithm,
                _permitLimit,
                _window,
                _segmentsPerWindow,
                _tokensPerPeriod)
            : RateLimitPolicyDefinition.Disabled;
}
