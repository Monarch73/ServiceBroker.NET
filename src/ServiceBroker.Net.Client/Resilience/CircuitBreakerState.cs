namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Operational state of a receive endpoint's circuit breaker gate.
/// </summary>
internal enum CircuitBreakerState
{
    Closed = 0,
    Open = 1,
    HalfOpen = 2,
}
