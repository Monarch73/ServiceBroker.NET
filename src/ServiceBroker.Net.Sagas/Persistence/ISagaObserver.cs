namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Lifecycle observer invoked strictly after a saga mutation has been committed or deleted by its repository.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public interface ISagaObserver<in TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Invoked after a new saga instance is created and committed.
    /// </summary>
    /// <param name="instance">The newly created saga state snapshot.</param>
    /// <param name="machineName">The logical state machine name.</param>
    /// <param name="eventName">The event that created the saga.</param>
    /// <param name="cancellationToken">Token used to cancel the notification.</param>
    Task OnCreatedAsync(
        TState instance,
        string machineName,
        string eventName,
        CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked after a saga instance transitions between distinct states and commits.
    /// </summary>
    /// <param name="instance">The updated saga state snapshot.</param>
    /// <param name="machineName">The logical state machine name.</param>
    /// <param name="eventName">The event triggering the transition.</param>
    /// <param name="fromState">The previous state name.</param>
    /// <param name="toState">The new state name.</param>
    /// <param name="cancellationToken">Token used to cancel the notification.</param>
    Task OnTransitionedAsync(
        TState instance,
        string machineName,
        string eventName,
        string fromState,
        string toState,
        CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked after an existing saga instance is mutated in place (without changing state) and commits.
    /// </summary>
    /// <param name="instance">The updated saga state snapshot.</param>
    /// <param name="machineName">The logical state machine name.</param>
    /// <param name="eventName">The event that updated the saga.</param>
    /// <param name="cancellationToken">Token used to cancel the notification.</param>
    Task OnUpdatedAsync(
        TState instance,
        string machineName,
        string eventName,
        CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked after a saga instance reaches its final state and commits (or is deleted).
    /// </summary>
    /// <param name="instance">The finalized saga state snapshot.</param>
    /// <param name="machineName">The logical state machine name.</param>
    /// <param name="eventName">The event that finalized the saga.</param>
    /// <param name="deleted"><see langword="true"/> if the repository deleted the saga instance; otherwise, <see langword="false"/>.</param>
    /// <param name="cancellationToken">Token used to cancel the notification.</param>
    Task OnFinalizedAsync(
        TState instance,
        string machineName,
        string eventName,
        bool deleted,
        CancellationToken cancellationToken = default) => Task.CompletedTask;
}
