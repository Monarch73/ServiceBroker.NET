using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Encapsulates saga instance loading, creation, concurrency control, atomic persistence/deletion,
/// and failure rollback behind a single unit-of-work execution boundary.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public interface ISagaRepository<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Resolves (or creates) the saga instance matching <paramref name="plan"/>, executes <paramref name="behavior"/>
    /// inside the repository's concurrency boundary, and persists or deletes the resulting state.
    /// </summary>
    /// <typeparam name="TMessage">The incoming event message type.</typeparam>
    /// <param name="plan">Correlation, creation, and retry metadata for the incoming event.</param>
    /// <param name="context">The active message consume context.</param>
    /// <param name="behavior">Delegate executing the compiled state-machine activities against the resolved instance.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The outcome describing whether an instance was found, created, persisted, deleted, or finalized.</returns>
    Task<SagaExecutionResult> SendAsync<TMessage>(
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        Func<SagaInstanceContext<TState, TMessage>, CancellationToken, Task<SagaExecutionResult>> behavior,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}
