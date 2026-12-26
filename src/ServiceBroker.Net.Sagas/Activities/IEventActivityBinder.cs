namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Marker interface for fluent saga event and lifecycle activity binders attached to a state machine rule.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public interface IEventActivityBinder<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Gets the event targeted by this activity binder, or <see langword="null"/> for state lifecycle hooks.
    /// </summary>
    SagaEvent? SagaEvent { get; }

    /// <summary>
    /// Gets a value indicating whether the event should be ignored without mutating state or raising unhandled errors.
    /// </summary>
    bool IsIgnored { get; }
}
