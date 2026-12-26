namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class ActionActivityStep<TState>(Action<BehaviorContext<TState>> action)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
{
    private readonly Action<BehaviorContext<TState>> _action = action ?? throw new ArgumentNullException(nameof(action));

    public Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _action(context);
        return Task.CompletedTask;
    }
}
