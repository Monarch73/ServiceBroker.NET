namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Dependency-injected strongly typed activity executed within a saga event handler pipeline.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The triggering message contract type.</typeparam>
public interface ISagaActivity<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Executes the activity against the supplied typed saga behavior context.
    /// </summary>
    /// <param name="context">The active typed saga behavior context.</param>
    /// <param name="cancellationToken">The cancellation token for the current delivery.</param>
    /// <returns>A task representing the asynchronous activity execution.</returns>
    Task ExecuteAsync(BehaviorContext<TState, TMessage> context, CancellationToken cancellationToken = default);
}
