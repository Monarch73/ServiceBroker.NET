namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Contract implemented by all persisted saga state instances managed by <see cref="ServiceBrokerStateMachine{TState}"/>.
/// </summary>
public interface ISagaState
{
    /// <summary>
    /// Gets or sets the unique correlation identifier identifying this saga instance.
    /// </summary>
    Guid CorrelationId { get; set; }

    /// <summary>
    /// Gets or sets the name of the saga's current state.
    /// </summary>
    string CurrentState { get; set; }

    /// <summary>
    /// Gets or sets the monotonically increasing optimistic-concurrency version counter.
    /// </summary>
    int Version { get; set; }
}
