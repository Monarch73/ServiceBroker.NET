using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class RetryConfiguratorImpl : IRetryConfigurator
{
    private RetryPolicyKind _kind = RetryPolicyKind.None;
    private int _retryLimit;
    private TimeSpan _fixedInterval;
    private TimeSpan[] _intervals = [];
    private TimeSpan _minInterval;
    private TimeSpan _maxInterval;
    private TimeSpan _delta;
    private bool _useJitter = true;
    private readonly List<ExceptionFilterRule> _handleRules = [];
    private readonly List<ExceptionFilterRule> _ignoreRules = [];

    public IRetryConfigurator None()
    {
        _kind = RetryPolicyKind.None;
        _retryLimit = 0;
        return this;
    }

    public IRetryConfigurator Immediate(int retryLimit)
    {
        if (retryLimit < 0)
        {
            throw new ServiceBrokerConfigurationException("Retry limit cannot be negative.");
        }

        _kind = retryLimit == 0 ? RetryPolicyKind.None : RetryPolicyKind.Immediate;
        _retryLimit = retryLimit;
        return this;
    }

    public IRetryConfigurator Interval(int retryLimit, TimeSpan interval)
    {
        if (retryLimit < 0)
        {
            throw new ServiceBrokerConfigurationException("Retry limit cannot be negative.");
        }

        if (interval < TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Retry interval cannot be negative.");
        }

        _kind = retryLimit == 0 ? RetryPolicyKind.None : RetryPolicyKind.Interval;
        _retryLimit = retryLimit;
        _fixedInterval = interval;
        return this;
    }

    public IRetryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals)
    {
        if (intervals.IsEmpty)
        {
            _kind = RetryPolicyKind.None;
            _retryLimit = 0;
            _intervals = [];
            return this;
        }

        var copy = new TimeSpan[intervals.Length];
        for (int i = 0; i < intervals.Length; i++)
        {
            if (intervals[i] < TimeSpan.Zero)
            {
                throw new ServiceBrokerConfigurationException("Retry intervals cannot be negative.");
            }

            copy[i] = intervals[i];
        }

        _kind = RetryPolicyKind.Intervals;
        _retryLimit = copy.Length;
        _intervals = copy;
        return this;
    }

    public IRetryConfigurator Exponential(
        int retryLimit,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        TimeSpan? delta = null,
        bool useJitter = true)
    {
        if (retryLimit < 0)
        {
            throw new ServiceBrokerConfigurationException("Retry limit cannot be negative.");
        }

        if (minInterval < TimeSpan.Zero || maxInterval < minInterval)
        {
            throw new ServiceBrokerConfigurationException("Exponential retry requires 0 <= minInterval <= maxInterval.");
        }

        if (delta is { } d && d < TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Exponential retry delta cannot be negative.");
        }

        _kind = retryLimit == 0 ? RetryPolicyKind.None : RetryPolicyKind.Exponential;
        _retryLimit = retryLimit;
        _minInterval = minInterval;
        _maxInterval = maxInterval;
        _delta = delta ?? TimeSpan.Zero;
        _useJitter = useJitter;
        return this;
    }

    public IRetryConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        Func<Exception, bool>? wrapped = predicate is null ? null : ex => predicate((TException)ex);
        _handleRules.Add(new ExceptionFilterRule(typeof(TException), wrapped));
        return this;
    }

    public IRetryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception
    {
        Func<Exception, bool>? wrapped = predicate is null ? null : ex => predicate((TException)ex);
        _ignoreRules.Add(new ExceptionFilterRule(typeof(TException), wrapped));
        return this;
    }

    public RetryPolicyDefinition Build() => new(
        _kind,
        _retryLimit,
        _fixedInterval,
        _intervals,
        _minInterval,
        _maxInterval,
        _delta,
        _useJitter,
        _handleRules.ToArray(),
        _ignoreRules.ToArray());
}
