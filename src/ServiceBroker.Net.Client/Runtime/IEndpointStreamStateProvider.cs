namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Read-only provider exposing current gRPC <c>ConsumeStream</c> lifecycle states per configured receive endpoint.
/// </summary>
internal interface IEndpointStreamStateProvider
{
    /// <summary>
    /// Gets the current <see cref="EndpointStreamState"/> for <paramref name="endpointName"/>,
    /// returning <see cref="EndpointStreamState.Stopped"/> if no active state is recorded.
    /// </summary>
    EndpointStreamState GetEndpointState(string endpointName);

    /// <summary>
    /// Returns a point-in-time snapshot of recorded endpoint states keyed case-insensitively by endpoint name.
    /// </summary>
    IReadOnlyDictionary<string, EndpointStreamState> GetEndpointStates();

    /// <summary>
    /// Attempts to retrieve the current kill switch state label (for example <c>"Open"</c> or <c>"HalfOpen"</c>)
    /// for <paramref name="endpointName"/> while paused.
    /// </summary>
    bool TryGetKillSwitchState(string endpointName, out string? state)
    {
        state = null;
        return false;
    }
}
