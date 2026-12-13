using System.Collections.Concurrent;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Thread-safe, atomic state store for receive endpoint <c>ConsumeStream</c> lifecycles.
/// </summary>
internal sealed class EndpointStreamStateTracker : IEndpointStreamStateProvider
{
    private readonly ConcurrentDictionary<string, StateCell> _states = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Records the initial state for <paramref name="endpointName"/> at supervisor startup.
    /// </summary>
    public void SetInitialState(string endpointName, EndpointStreamState initialState)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        _states[endpointName] = new StateCell(initialState);
    }

    /// <summary>
    /// Unconditionally transitions <paramref name="endpointName"/> to <paramref name="next"/> and returns the previous state.
    /// Returns <see cref="EndpointStreamState.Stopped"/> without creating a zombie entry if the endpoint is absent or cleared.
    /// </summary>
    public EndpointStreamState TransitionState(string endpointName, EndpointStreamState next)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return _states.TryGetValue(endpointName, out StateCell? cell)
            ? cell.Exchange(next)
            : EndpointStreamState.Stopped;
    }

    /// <summary>
    /// Atomically transitions <paramref name="endpointName"/> from <paramref name="expected"/> to <paramref name="next"/>.
    /// Returns <see langword="false"/> if the endpoint is absent, cleared, or currently in a different state.
    /// </summary>
    public bool TryTransitionState(string endpointName, EndpointStreamState expected, EndpointStreamState next)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return _states.TryGetValue(endpointName, out StateCell? cell)
            && cell.CompareExchange(expected, next);
    }

    /// <summary>
    /// Removes all tracked endpoint states on shutdown or startup-failure cleanup.
    /// </summary>
    public void Clear() => _states.Clear();

    /// <inheritdoc />
    public EndpointStreamState GetEndpointState(string endpointName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return _states.TryGetValue(endpointName, out StateCell? cell)
            ? cell.State
            : EndpointStreamState.Stopped;
    }

    /// <inheritdoc />
    public IReadOnlyDictionary<string, EndpointStreamState> GetEndpointStates()
    {
        var snapshot = new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, StateCell> entry in _states)
        {
            snapshot[entry.Key] = entry.Value.State;
        }

        return snapshot;
    }

    private sealed class StateCell(EndpointStreamState initialState)
    {
        private int _state = (int)initialState;

        public EndpointStreamState State => (EndpointStreamState)Volatile.Read(ref _state);

        public EndpointStreamState Exchange(EndpointStreamState next) =>
            (EndpointStreamState)Interlocked.Exchange(ref _state, (int)next);

        public bool CompareExchange(EndpointStreamState expected, EndpointStreamState next) =>
            Interlocked.CompareExchange(ref _state, (int)next, (int)expected) == (int)expected;
    }
}
