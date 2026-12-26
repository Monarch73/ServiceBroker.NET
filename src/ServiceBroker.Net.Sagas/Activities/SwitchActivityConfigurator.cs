namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class SwitchActivityConfigurator<TState, TMessage, TKey>(
    SagaEvent<TMessage> sagaEvent,
    IEqualityComparer<TKey>? comparer = null)
    : ISwitchActivityConfigurator<TState, TMessage, TKey>
    where TState : class, ISagaState
    where TMessage : class
    where TKey : notnull
{
    private readonly SagaEvent<TMessage> _sagaEvent = sagaEvent ?? throw new ArgumentNullException(nameof(sagaEvent));
    private readonly Dictionary<TKey, IReadOnlyList<ISagaActivityStep<TState>>> _cases = new(comparer);
    private IReadOnlyList<ISagaActivityStep<TState>>? _defaultSteps;

    public ISwitchActivityConfigurator<TState, TMessage, TKey> WhenCase(
        TKey key,
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(configure);

        EventActivityBinder<TState, TMessage> binder = configure(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        ArgumentNullException.ThrowIfNull(binder);
        _cases[key] = [.. binder.Steps];
        return this;
    }

    public ISwitchActivityConfigurator<TState, TMessage, TKey> DefaultCase(
        Func<EventActivityBinder<TState, TMessage>, EventActivityBinder<TState, TMessage>> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        EventActivityBinder<TState, TMessage> binder = configure(new EventActivityBinder<TState, TMessage>(_sagaEvent));
        ArgumentNullException.ThrowIfNull(binder);
        _defaultSteps = [.. binder.Steps];
        return this;
    }

    public SwitchActivityStep<TState, TMessage, TKey> Build(Func<BehaviorContext<TState, TMessage>, TKey> selector) =>
        new(selector, new Dictionary<TKey, IReadOnlyList<ISagaActivityStep<TState>>>(_cases, _cases.Comparer), _defaultSteps);
}
