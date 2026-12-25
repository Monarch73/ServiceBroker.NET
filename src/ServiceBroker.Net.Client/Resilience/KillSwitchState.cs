namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Operational state of a receive endpoint's kill switch coordinator.
/// </summary>
internal enum KillSwitchState
{
    Closed = 0,
    Open = 1,
    HalfOpen = 2,
}
