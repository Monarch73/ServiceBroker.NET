using System.Linq.Expressions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class CompiledCorrelationPredicate<TState, TMessage>(
    Func<ConsumeContext<TMessage>, Expression<Func<TState, bool>>?> predicateFactory,
    Func<TState, ConsumeContext<TMessage>, bool> inMemoryPredicate)
    where TState : class, ISagaState
    where TMessage : class
{
    public Func<ConsumeContext<TMessage>, Expression<Func<TState, bool>>?> PredicateFactory { get; } = predicateFactory;

    public Func<TState, ConsumeContext<TMessage>, bool> InMemoryPredicate { get; } = inMemoryPredicate;
}
