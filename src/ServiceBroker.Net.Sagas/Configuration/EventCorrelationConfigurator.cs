using System.Linq.Expressions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Sagas.Exceptions;

namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class EventCorrelationConfigurator<TState, TMessage>(
    SagaEvent<TMessage> sagaEvent,
    MissingInstancePolicy defaultMissingPolicy = MissingInstancePolicy.Fault)
    : IEventCorrelationConfigurator<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    private readonly SagaEvent<TMessage> _sagaEvent = sagaEvent ?? throw new ArgumentNullException(nameof(sagaEvent));
    private Func<ConsumeContext<TMessage>, Guid>? _correlationIdSelector;
    private CompiledCorrelationPredicate<TState, TMessage>? _predicate;
    private Func<ConsumeContext<TMessage>, Guid>? _selectId;
    private Func<ConsumeContext<TMessage>, TState>? _sagaFactory;
    private MissingInstancePolicy _missingPolicy = defaultMissingPolicy;
    private Func<ConsumeContext<TMessage>, Task>? _missingHandler;

    public bool InsertOnInitial { get; set; } = true;

    public IEventCorrelationConfigurator<TState, TMessage> CorrelateById(Func<ConsumeContext<TMessage>, Guid> selector)
    {
        ArgumentNullException.ThrowIfNull(selector);
        _predicate = null;
        _correlationIdSelector = ctx => SagaCorrelationExpressionBuilder.ValidateCorrelationId(selector(ctx), _sagaEvent.Name);
        return this;
    }

    public IEventCorrelationConfigurator<TState, TMessage> CorrelateByContextId()
    {
        _predicate = null;
        _correlationIdSelector = ctx =>
            ctx.CorrelationId is { } id
                ? SagaCorrelationExpressionBuilder.ValidateCorrelationId(id, _sagaEvent.Name)
                : throw new SagaCorrelationException(
                    $"Event '{_sagaEvent.Name}' requires a non-empty envelope CorrelationId header.");
        return this;
    }

    public IEventCorrelationConfigurator<TState, TMessage> CorrelateBy<TProperty>(
        Expression<Func<TState, TProperty>> stateProperty,
        Func<ConsumeContext<TMessage>, TProperty> messageSelector)
    {
        _correlationIdSelector = null;
        _predicate = SagaCorrelationExpressionBuilder.Build(stateProperty, messageSelector);
        return this;
    }

    public IEventCorrelationConfigurator<TState, TMessage> SelectId(Func<ConsumeContext<TMessage>, Guid> selector)
    {
        ArgumentNullException.ThrowIfNull(selector);
        _selectId = ctx => SagaCorrelationExpressionBuilder.ValidateCorrelationId(selector(ctx), _sagaEvent.Name);
        return this;
    }

    public IEventCorrelationConfigurator<TState, TMessage> SetSagaFactory(Func<ConsumeContext<TMessage>, TState> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        _sagaFactory = factory;
        return this;
    }

    public IEventCorrelationConfigurator<TState, TMessage> OnMissingInstance(
        Action<IMissingInstanceConfigurator<TState, TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var missingCfg = new MissingInstanceConfigurator<TState, TMessage>();
        configure(missingCfg);
        _missingPolicy = missingCfg.Policy;
        _missingHandler = missingCfg.Handler;
        return this;
    }

    public CompiledEventCorrelation<TState, TMessage> Build()
    {
        if (_correlationIdSelector is null && _predicate is null)
        {
            throw new SagaCorrelationException(
                $"Event '{_sagaEvent.Name}' must configure correlation using CorrelateById, CorrelateByContextId, or CorrelateBy.");
        }

        return new CompiledEventCorrelation<TState, TMessage>(
            _sagaEvent,
            _correlationIdSelector,
            _predicate,
            _selectId,
            _sagaFactory,
            InsertOnInitial,
            _missingPolicy,
            _missingHandler);
    }
}
