namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Cohesive per-endpoint container holding optional resilience engine instances.
/// </summary>
internal sealed class EndpointResiliencePipeline
{
    public static readonly EndpointResiliencePipeline Empty = new(
        endpointName: string.Empty,
        killSwitch: null,
        circuitBreaker: null,
        rateLimiter: null);

    public EndpointResiliencePipeline(
        string endpointName,
        KillSwitchCoordinator? killSwitch,
        CircuitBreakerGate? circuitBreaker,
        EndpointRateLimiter? rateLimiter)
    {
        EndpointName = endpointName;
        KillSwitch = killSwitch;
        CircuitBreaker = circuitBreaker;
        RateLimiter = rateLimiter;
    }

    public string EndpointName { get; }

    public KillSwitchCoordinator? KillSwitch { get; }

    public CircuitBreakerGate? CircuitBreaker { get; }

    public EndpointRateLimiter? RateLimiter { get; }
}
