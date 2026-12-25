namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Connection lifecycle state for a client receive endpoint's gRPC <c>ConsumeStream</c> (<c>SPEC-08</c> Section 7.2).
/// </summary>
internal enum EndpointStreamState
{
    Stopped = 0,
    Connected = 1,
    Reconnecting = 2,
    Paused = 3,
}
