using System.Linq.Expressions;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Scoped in-memory implementation of <see cref="ISagaRepository{TState}"/> and <see cref="ISagaQueryRepository{TState}"/>
/// providing per-<c>CorrelationId</c> serialization, JSON snapshot rollback on failure, and outgoing-buffer cleanup.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public sealed class InMemorySagaRepository<TState> : ISagaRepository<TState>, ISagaQueryRepository<TState>
    where TState : class, ISagaState
{
    private readonly InMemorySagaStore<TState> _store;
    private readonly IServiceProvider _scopedServices;
    private readonly IBrokerConsumeOutgoingScope? _outgoingScope;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemorySagaRepository{TState}"/> class.
    /// </summary>
    /// <param name="store">The singleton in-memory store holding saga instances and per-ID locks.</param>
    /// <param name="scopedServices">The scoped service provider for the active message delivery.</param>
    /// <param name="outgoingScope">Optional outgoing consume scope used to discard buffered sends/publishes on failure.</param>
    public InMemorySagaRepository(
        InMemorySagaStore<TState> store,
        IServiceProvider scopedServices,
        IBrokerConsumeOutgoingScope? outgoingScope = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(scopedServices);

        _store = store;
        _scopedServices = scopedServices;
        _outgoingScope = outgoingScope;
    }

    /// <inheritdoc />
    public Task<SagaExecutionResult> SendAsync<TMessage>(
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        Func<SagaInstanceContext<TState, TMessage>, CancellationToken, Task<SagaExecutionResult>> behavior,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        _store.ExecuteAsync(
            plan,
            context,
            _scopedServices,
            behavior,
            onFailure: _outgoingScope is null ? null : _outgoingScope.ClearBufferedOutgoing,
            cancellationToken);

    /// <inheritdoc />
    public Task<TState?> FindByIdAsync(Guid correlationId, CancellationToken cancellationToken = default) =>
        _store.FindByIdAsync(correlationId, cancellationToken);

    /// <inheritdoc />
    public Task<IReadOnlyList<TState>> QueryAsync(
        Expression<Func<TState, bool>>? predicate = null,
        CancellationToken cancellationToken = default) =>
        _store.QueryAsync(predicate, cancellationToken);
}
