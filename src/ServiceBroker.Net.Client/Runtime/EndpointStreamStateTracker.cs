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
    /// Atomically transitions <paramref name="endpointName"/> from an active stream state
    /// (<see cref="EndpointStreamState.Connected"/> or <see cref="EndpointStreamState.Paused"/>)
    /// to <paramref name="next"/> and updates its kill switch state label under a single lock.
    /// Returns <see langword="false"/> without modifying the label if the endpoint is absent, cleared,
    /// or not currently in an active state.
    /// </summary>
    public bool TryTransitionActiveStateWithKillSwitch(
        string endpointName,
        EndpointStreamState next,
        string? killSwitchState)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return _states.TryGetValue(endpointName, out StateCell? cell)
            && cell.TryTransitionActiveWithKillSwitch(next, killSwitchState);
    }

    /// <summary>
    /// Updates the optional kill switch state label (for example <c>"Open"</c> or <c>"HalfOpen"</c>) for
    /// <paramref name="endpointName"/> without creating a zombie entry if the endpoint is absent or cleared.
    /// </summary>
    public void SetKillSwitchState(string endpointName, string? state)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        if (_states.TryGetValue(endpointName, out StateCell? cell))
        {
            cell.SetKillSwitchState(state);
        }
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

    /// <inheritdoc />
    public bool TryGetKillSwitchState(string endpointName, out string? state)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        if (_states.TryGetValue(endpointName, out StateCell? cell))
        {
            return cell.TryGetKillSwitchState(out state);
        }

        state = null;
        return false;
    }

    private sealed class StateCell(EndpointStreamState initialState)
    {
        private readonly Lock _gate = new();
        private EndpointStreamState _state = initialState;
        private string? _killSwitchState;

        public EndpointStreamState State
        {
            get
            {
                lock (_gate)
                {
                    return _state;
                }
            }
        }

        public EndpointStreamState Exchange(EndpointStreamState next)
        {
            lock (_gate)
            {
                EndpointStreamState previous = _state;
                _state = next;
                if (next != EndpointStreamState.Paused)
                {
                    _killSwitchState = null;
                }

                return previous;
            }
        }

        public bool CompareExchange(EndpointStreamState expected, EndpointStreamState next)
        {
            lock (_gate)
            {
                if (_state != expected)
                {
                    return false;
                }

                _state = next;
                if (next != EndpointStreamState.Paused)
                {
                    _killSwitchState = null;
                }

                return true;
            }
        }

        public bool TryTransitionActiveWithKillSwitch(EndpointStreamState next, string? killSwitchState)
        {
            lock (_gate)
            {
                if (_state is not (EndpointStreamState.Connected or EndpointStreamState.Paused))
                {
                    return false;
                }

                _state = next;
                _killSwitchState = next == EndpointStreamState.Paused ? killSwitchState : null;
                return true;
            }
        }

        public void SetKillSwitchState(string? state)
        {
            lock (_gate)
            {
                _killSwitchState = state;
            }
        }

        public bool TryGetKillSwitchState(out string? state)
        {
            lock (_gate)
            {
                state = _killSwitchState;
                return state is not null;
            }
        }
    }
}
