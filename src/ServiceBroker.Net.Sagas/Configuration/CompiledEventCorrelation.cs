using System.Linq.Expressions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class CompiledEventCorrelation<TState, TMessage>(
    SagaEvent<TMessage> sagaEvent,
    Func<ConsumeContext<TMessage>, Guid>? correlationIdSelector,
    CompiledCorrelationPredicate<TState, TMessage>? predicate,
    Func<ConsumeContext<TMessage>, Guid>? selectId,
    Func<ConsumeContext<TMessage>, TState>? sagaFactory,
    bool insertOnInitial,
    MissingInstancePolicy missingInstancePolicy,
    Func<ConsumeContext<TMessage>, Task>? missingInstanceHandler)
    : ICompiledEventCorrelation
    where TState : class, ISagaState
    where TMessage : class
{
    public SagaEvent<TMessage> TypedEvent { get; } = sagaEvent;

    public SagaEvent Event => TypedEvent;

    public Type MessageType => typeof(TMessage);

    public bool UsesCorrelationId => CorrelationIdSelector is not null;

    public bool HasSagaFactory => SagaFactory is not null;

    public Func<ConsumeContext<TMessage>, Guid>? CorrelationIdSelector { get; } = correlationIdSelector;

    public Func<ConsumeContext<TMessage>, Expression<Func<TState, bool>>?>? PredicateFactory => predicate?.PredicateFactory;

    public Func<TState, ConsumeContext<TMessage>, bool>? InMemoryPredicate => predicate?.InMemoryPredicate;

    public Func<ConsumeContext<TMessage>, Guid>? SelectId { get; } = selectId;

    public Func<ConsumeContext<TMessage>, TState>? SagaFactory { get; } = sagaFactory;

    public bool InsertOnInitial { get; } = insertOnInitial;

    public MissingInstancePolicy MissingInstancePolicy { get; } = missingInstancePolicy;

    public Func<ConsumeContext<TMessage>, Task>? MissingInstanceHandler { get; } = missingInstanceHandler;
}
