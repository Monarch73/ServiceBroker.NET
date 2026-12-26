namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class AsyncActionActivityStep<TState>(Func<BehaviorContext<TState>, Task> action)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
{
    private readonly Func<BehaviorContext<TState>, Task> _action = action ?? throw new ArgumentNullException(nameof(action));

    public Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _action(context);
    }
}
