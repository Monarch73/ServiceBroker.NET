using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Immutable compiled retry/redelivery policy definition shared by Tier 1 immediate retries and Tier 2 delayed redelivery.
/// </summary>
internal sealed class RetryPolicyDefinition
{
    private const int MaxBackoffExponent = 20;
    private const double MinFallbackStepMs = 1.0;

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
                double stepMs = Delta > TimeSpan.Zero ? Delta.TotalMilliseconds : Math.Max(MinFallbackStepMs, minMs);
                double ceilingMs = Math.Min(maxMs, minMs + (stepMs * (Math.Pow(2.0, Math.Min(attemptIndex, MaxBackoffExponent)) - 1.0)));
                if (attemptIndex > 0 && Delta <= TimeSpan.Zero)
                {
                    ceilingMs = Math.Min(maxMs, stepMs * Math.Pow(2.0, Math.Min(attemptIndex, MaxBackoffExponent)));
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
