using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class DelayedRedeliveryConfigurator : IDelayedRedeliveryConfigurator
{
    private readonly RetryConfigurator _inner = new();

    public IDelayedRedeliveryConfigurator None()
    {
        _inner.None();
        return this;
    }

    public IDelayedRedeliveryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals)
    {
        foreach (TimeSpan span in intervals)
        {
            if (span < ServiceBrokerClientDefaults.MinDelayedRedeliveryInterval)
            {
                throw new ServiceBrokerConfigurationException(
                    "Delayed redelivery intervals must be at least 1 second (SQL Server BEGIN CONVERSATION TIMER granularity; ADR-008).");
            }
        }

        _inner.Intervals(intervals);
        return this;
    }

    public IDelayedRedeliveryConfigurator Exponential(
        int retryLimit,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        bool useJitter = true)
    {
        if (retryLimit > 0 && minInterval < ServiceBrokerClientDefaults.MinDelayedRedeliveryInterval)
        {
            throw new ServiceBrokerConfigurationException(
                "Delayed redelivery minInterval must be at least 1 second (SQL Server BEGIN CONVERSATION TIMER granularity; ADR-008).");
        }

        _inner.Exponential(retryLimit, minInterval, maxInterval, delta: null, useJitter: useJitter);
        return this;
    }

    public IDelayedRedeliveryConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        _inner.Handle(predicate);
        return this;
    }

    public IDelayedRedeliveryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        _inner.Ignore(predicate);
        return this;
    }

    public RetryPolicyDefinition Build() => _inner.Build(excludeCircuitBreakerOpenByDefault: false);
}
