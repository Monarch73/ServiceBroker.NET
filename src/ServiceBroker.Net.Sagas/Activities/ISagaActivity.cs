namespace ServiceBroker.Net.Sagas.Activities;

/// <summary>
/// Dependency-injected untyped activity executed within a saga lifecycle hook or transition pipeline.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public interface ISagaActivity<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Executes the activity against the supplied saga behavior context.
    /// </summary>
    /// <param name="context">The active untyped saga behavior context.</param>
    /// <param name="cancellationToken">The cancellation token for the current delivery.</param>
    /// <returns>A task representing the asynchronous activity execution.</returns>
    Task ExecuteAsync(BehaviorContext<TState> context, CancellationToken cancellationToken = default);
}
