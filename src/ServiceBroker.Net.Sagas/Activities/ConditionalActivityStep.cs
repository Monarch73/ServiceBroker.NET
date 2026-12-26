namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class ConditionalActivityStep<TState>(
    Func<BehaviorContext<TState>, Task<bool>> predicate,
    IReadOnlyList<ISagaActivityStep<TState>> thenSteps,
    IReadOnlyList<ISagaActivityStep<TState>>? elseSteps)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
{
    private readonly Func<BehaviorContext<TState>, Task<bool>> _predicate =
        predicate ?? throw new ArgumentNullException(nameof(predicate));

    private readonly IReadOnlyList<ISagaActivityStep<TState>> _thenSteps =
        thenSteps ?? throw new ArgumentNullException(nameof(thenSteps));

    public async Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        bool result = await _predicate(context).ConfigureAwait(false);
        IReadOnlyList<ISagaActivityStep<TState>>? branch = result ? _thenSteps : elseSteps;
        if (branch is null)
        {
            return;
        }

        for (int i = 0; i < branch.Count; i++)
        {
            await branch[i].ExecuteAsync(context, host, cancellationToken).ConfigureAwait(false);
        }
    }
}
