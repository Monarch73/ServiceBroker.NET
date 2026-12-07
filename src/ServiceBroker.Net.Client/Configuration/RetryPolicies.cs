namespace ServiceBroker.Net.Client;

/// <summary>
/// Fluent configurator for Tier 1 immediate in-process consumer retries (<c>FR-036</c>, <c>SPEC-06</c>, <c>SPEC-08</c>).
/// </summary>
public interface IRetryConfigurator
{
    /// <summary>Disables immediate retries (zero retry attempts).</summary>
    IRetryConfigurator None();

    /// <summary>Retries immediately with zero delay up to <paramref name="retryLimit"/> times.</summary>
    IRetryConfigurator Immediate(int retryLimit);

    /// <summary>Retries with a fixed <paramref name="interval"/> delay up to <paramref name="retryLimit"/> times.</summary>
    IRetryConfigurator Interval(int retryLimit, TimeSpan interval);

    /// <summary>Retries using an explicit ordered sequence of delay intervals.</summary>
    IRetryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals);

    /// <summary>Retries using exponential backoff bounded by <paramref name="minInterval"/> and <paramref name="maxInterval"/>.</summary>
    IRetryConfigurator Exponential(
        int retryLimit,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        TimeSpan? delta = null,
        bool useJitter = true);

    /// <summary>Restricts retries to exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>).</summary>
    IRetryConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception;

    /// <summary>Excludes exceptions matching <typeparamref name="TException"/> (and optional <paramref name="predicate"/>) from retries.</summary>
    IRetryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
}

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

internal enum RetryPolicyKind
{
    None = 0,
    Immediate = 1,
    Interval = 2,
    Intervals = 3,
    Exponential = 4,
}

internal sealed record ExceptionFilterRule(Type ExceptionType, Func<Exception, bool>? Predicate)
{
    public bool Matches(Exception exception) =>
        ExceptionType.IsInstanceOfType(exception) && (Predicate is null || Predicate(exception));
}

/// <summary>
/// Immutable compiled retry/redelivery policy definition shared by Tier 1 immediate retries and Tier 2 delayed redelivery.
/// </summary>
internal sealed class RetryPolicyDefinition
{
    public static readonly RetryPolicyDefinition Disabled = new(
        RetryPolicyKind.None,
        retryLimit: 0,
        fixedInterval: TimeSpan.Zero,
        intervals: [],
        minInterval: TimeSpan.Zero,
        maxInterval: TimeSpan.Zero,
        delta: TimeSpan.Zero,
        useJitter: false,
        handleRules: [],
        ignoreRules: []);

    public RetryPolicyDefinition(
        RetryPolicyKind kind,
        int retryLimit,
        TimeSpan fixedInterval,
        IReadOnlyList<TimeSpan> intervals,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        TimeSpan delta,
        bool useJitter,
        IReadOnlyList<ExceptionFilterRule> handleRules,
        IReadOnlyList<ExceptionFilterRule> ignoreRules)
    {
        Kind = kind;
        RetryLimit = retryLimit;
        FixedInterval = fixedInterval;
        Intervals = intervals;
        MinInterval = minInterval;
        MaxInterval = maxInterval;
        Delta = delta;
        UseJitter = useJitter;
        HandleRules = handleRules;
        IgnoreRules = ignoreRules;
    }

    public RetryPolicyKind Kind { get; }
    public int RetryLimit { get; }
    public TimeSpan FixedInterval { get; }
    public IReadOnlyList<TimeSpan> Intervals { get; }
    public TimeSpan MinInterval { get; }
    public TimeSpan MaxInterval { get; }
    public TimeSpan Delta { get; }
    public bool UseJitter { get; }
    public IReadOnlyList<ExceptionFilterRule> HandleRules { get; }
    public IReadOnlyList<ExceptionFilterRule> IgnoreRules { get; }

    public bool IsEnabled => Kind != RetryPolicyKind.None && RetryLimit > 0;

    /// <summary>
    /// Evaluates whether <paramref name="exception"/> is eligible for retry under this policy (<c>SPEC-08</c> §2.2).
    /// Denylist (<c>Ignore</c>) always takes precedence over allowlist (<c>Handle</c>).
    /// </summary>
    public bool ShouldRetry(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        if (!IsEnabled)
        {
            return false;
        }

        if (exception is OutOfMemoryException or MessageSerializationException)
        {
            return false;
        }

        foreach (ExceptionFilterRule ignore in IgnoreRules)
        {
            if (ignore.Matches(exception))
            {
                return false;
            }
        }

        if (HandleRules.Count > 0)
        {
            foreach (ExceptionFilterRule handle in HandleRules)
            {
                if (handle.Matches(exception))
                {
                    return true;
                }
            }

            return false;
        }

        return true;
    }

    /// <summary>
    /// Computes the backoff delay for zero-based retry index <paramref name="attemptIndex"/>, or returns <see langword="false"/> if exhausted.
    /// </summary>
    public bool TryGetDelay(int attemptIndex, out TimeSpan delay, double? randomSample = null)
    {
        if (!IsEnabled || attemptIndex < 0 || attemptIndex >= RetryLimit)
        {
            delay = TimeSpan.Zero;
            return false;
        }

        switch (Kind)
        {
            case RetryPolicyKind.Immediate:
                delay = TimeSpan.Zero;
                return true;

            case RetryPolicyKind.Interval:
                delay = FixedInterval;
                return true;

            case RetryPolicyKind.Intervals:
                delay = Intervals[attemptIndex];
                return true;

            case RetryPolicyKind.Exponential:
                double minMs = Math.Max(0.0, MinInterval.TotalMilliseconds);
                double maxMs = Math.Max(minMs, MaxInterval.TotalMilliseconds);
                double stepMs = Delta > TimeSpan.Zero ? Delta.TotalMilliseconds : Math.Max(1.0, minMs);
                double ceilingMs = Math.Min(maxMs, minMs + (stepMs * (Math.Pow(2.0, Math.Min(attemptIndex, 20)) - 1.0)));
                if (attemptIndex > 0 && Delta <= TimeSpan.Zero)
                {
                    ceilingMs = Math.Min(maxMs, stepMs * Math.Pow(2.0, Math.Min(attemptIndex, 20)));
                }

                if (!UseJitter)
                {
                    delay = TimeSpan.FromMilliseconds(ceilingMs);
                    return true;
                }

                double sample = Math.Clamp(randomSample ?? Random.Shared.NextDouble(), 0.0, 1.0);
                double jitteredMs = minMs + (sample * Math.Max(0.0, ceilingMs - minMs));
                delay = TimeSpan.FromMilliseconds(jitteredMs);
                return true;

            default:
                delay = TimeSpan.Zero;
                return false;
        }
    }

    /// <summary>
    /// Computes the maximum cumulative delay across all configured retry attempts (used for the 30-second Tier 1 startup warning, <c>FR-036</c>).
    /// </summary>
    public TimeSpan ComputeMaxTotalDelay()
    {
        if (!IsEnabled)
        {
            return TimeSpan.Zero;
        }

        double totalMs = 0;
        for (int i = 0; i < RetryLimit; i++)
        {
            if (TryGetDelay(i, out TimeSpan d, randomSample: 1.0))
            {
                totalMs += d.TotalMilliseconds;
            }
        }

        return TimeSpan.FromMilliseconds(totalMs);
    }
}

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

internal sealed class DelayedRedeliveryConfiguratorImpl : IDelayedRedeliveryConfigurator
{
    private readonly RetryConfiguratorImpl _inner = new();

    public IDelayedRedeliveryConfigurator None()
    {
        _inner.None();
        return this;
    }

    public IDelayedRedeliveryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals)
    {
        foreach (TimeSpan span in intervals)
        {
            if (span < TimeSpan.FromSeconds(1))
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
        if (retryLimit > 0 && minInterval < TimeSpan.FromSeconds(1))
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

    public RetryPolicyDefinition Build() => _inner.Build();
}
