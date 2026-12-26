namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class FinalizeActivityStep<TState>
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
{
    public Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return host.FinalizeAsync(context, cancellationToken);
    }
}
