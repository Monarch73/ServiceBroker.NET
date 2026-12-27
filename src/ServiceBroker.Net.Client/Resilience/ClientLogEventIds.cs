namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Structured logging event IDs emitted by client-side resilience (<c>5001</c>–<c>5009</c>),
/// fault/observer lifecycle pipelines (<c>6001</c>–<c>6004</c>), temporary endpoints (<c>7001</c>–<c>7003</c>),
/// batch consumers (<c>8001</c>–<c>8003</c>), and recurring scheduling (<c>9001</c>).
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
    public const int FaultEventPublished = 6001;
    public const int FaultEventBuildFailed = 6002;
    public const int FaultOfFaultSuppressed = 6003;
    public const int ObserverCallbackFaulted = 6004;
    public const int TemporaryEndpointUnregistered = 7001;
    public const int TemporaryEndpointUnregisterFailed = 7002;
    public const int TemporaryEndpointValidationRejected = 7003;
    public const int BatchFlushed = 8001;
    public const int BatchImmediateRetryScheduled = 8002;
    public const int BatchCreditsExceedDefaultServerLimit = 8003;
    public const int RecurringSchedulesDeclaredOnStartup = 9001;
}
