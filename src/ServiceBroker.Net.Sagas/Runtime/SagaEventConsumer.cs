using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Runtime;

/// <summary>
/// Open-generic consumer adapter routing incoming <typeparamref name="TMessage"/> deliveries to
/// <see cref="SagaMessageDispatcher{TStateMachine, TState}"/>.
/// Because this type is an open generic definition, assembly scanning (<c>AddConsumers</c>) ignores it automatically.
/// </summary>
/// <typeparam name="TStateMachine">The concrete state machine type.</typeparam>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The incoming event message contract type.</typeparam>
internal sealed class SagaEventConsumer<TStateMachine, TState, TMessage>(
    SagaMessageDispatcher<TStateMachine, TState> dispatcher,
    IServiceProvider scopedServices)
    : IConsumer<TMessage>
    where TStateMachine : ServiceBrokerStateMachine<TState>
    where TState : class, ISagaState
    where TMessage : class
{
    private readonly SagaMessageDispatcher<TStateMachine, TState> _dispatcher =
        dispatcher ?? throw new ArgumentNullException(nameof(dispatcher));

    private readonly IServiceProvider _scopedServices =
        scopedServices ?? throw new ArgumentNullException(nameof(scopedServices));

    public Task ConsumeAsync(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default) =>
        _dispatcher.DispatchAsync(context, _scopedServices, cancellationToken);
}
