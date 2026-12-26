namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class SwitchActivityStep<TState, TMessage, TKey>(
    Func<BehaviorContext<TState, TMessage>, TKey> selector,
    IReadOnlyDictionary<TKey, IReadOnlyList<ISagaActivityStep<TState>>> cases,
    IReadOnlyList<ISagaActivityStep<TState>>? defaultSteps)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TMessage : class
    where TKey : notnull
{
    private readonly Func<BehaviorContext<TState, TMessage>, TKey> _selector =
        selector ?? throw new ArgumentNullException(nameof(selector));

    private readonly IReadOnlyDictionary<TKey, IReadOnlyList<ISagaActivityStep<TState>>> _cases =
        cases ?? throw new ArgumentNullException(nameof(cases));

    public async Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var typedContext = (BehaviorContext<TState, TMessage>)context;
        TKey key = _selector(typedContext);

        IReadOnlyList<ISagaActivityStep<TState>>? steps =
            _cases.TryGetValue(key, out IReadOnlyList<ISagaActivityStep<TState>>? matched)
                ? matched
                : defaultSteps;

        if (steps is null)
        {
            return;
        }

        for (int i = 0; i < steps.Count; i++)
        {
            await steps[i].ExecuteAsync(context, host, cancellationToken).ConfigureAwait(false);
        }
    }
}
