namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Immutable compiled rate-limit policy definition for a receive endpoint.
/// </summary>
internal sealed class RateLimitPolicyDefinition
{
    public static readonly RateLimitPolicyDefinition Disabled = new(
        isEnabled: false,
        algorithm: RateLimitAlgorithm.SlidingWindow,
        permitLimit: 0,
        window: TimeSpan.Zero,
        segmentsPerWindow: ServiceBrokerClientDefaults.DefaultRateLimitSegmentsPerWindow,
        tokensPerPeriod: 0);

    public RateLimitPolicyDefinition(
        bool isEnabled,
        RateLimitAlgorithm algorithm,
        int permitLimit,
        TimeSpan window,
        int segmentsPerWindow,
        int tokensPerPeriod)
    {
        IsEnabled = isEnabled;
        Algorithm = algorithm;
        PermitLimit = permitLimit;
        Window = window;
        SegmentsPerWindow = segmentsPerWindow;
        TokensPerPeriod = tokensPerPeriod;
    }

    public bool IsEnabled { get; }
    public RateLimitAlgorithm Algorithm { get; }
    public int PermitLimit { get; }
    public TimeSpan Window { get; }
    public int SegmentsPerWindow { get; }
    public int TokensPerPeriod { get; }

    /// <summary>
    /// Computes the effective steady-state permits per second for concurrency startup warnings.
    /// </summary>
    public double GetPermitsPerSecond()
    {
        if (!IsEnabled || Window <= TimeSpan.Zero)
        {
            return double.PositiveInfinity;
        }

        int permitsPerCycle = Algorithm == RateLimitAlgorithm.TokenBucket ? TokensPerPeriod : PermitLimit;
        return permitsPerCycle / Window.TotalSeconds;
    }
}
