using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Execution context passed by an <see cref="ISagaRepository{TState}"/> into the saga dispatcher behavior callback.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The incoming message contract type.</typeparam>
public sealed class SagaInstanceContext<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Gets the resolved or newly created saga state instance.
    /// </summary>
    public required TState Instance { get; init; }

    /// <summary>
    /// Gets a value indicating whether <see cref="Instance"/> was newly created for this event dispatch.
    /// </summary>
    public required bool IsNew { get; init; }

    /// <summary>
    /// Gets the active message consume context.
    /// </summary>
    public required ConsumeContext<TMessage> ConsumeContext { get; init; }

    /// <summary>
    /// Gets the scoped <see cref="IServiceProvider"/> for the active message delivery.
    /// </summary>
    public required IServiceProvider ScopedServices { get; init; }
}
