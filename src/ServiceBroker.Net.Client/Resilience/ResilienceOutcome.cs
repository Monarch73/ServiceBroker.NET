namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Classified delivery outcome reported to kill switch and circuit breaker state machines.
/// </summary>
internal enum ResilienceOutcome
{
    Success = 0,
    TrackedFailure = 1,
    Ignored = 2,
}
