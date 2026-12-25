namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Structured logging event IDs (<c>5001</c>–<c>5009</c>) emitted by client-side resilience engines.
/// </summary>
internal static class ClientLogEventIds
{
    public const int KillSwitchTripped = 5001;
    public const int KillSwitchProbing = 5002;
    public const int KillSwitchClosed = 5003;
    public const int KillSwitchProbeFailed = 5004;
    public const int CircuitBreakerOpened = 5005;
    public const int CircuitBreakerHalfOpen = 5006;
    public const int CircuitBreakerClosed = 5007;
    public const int RateLimitWaitThrottled = 5008;
    public const int RateLimitConcurrencyWarning = 5009;
}
