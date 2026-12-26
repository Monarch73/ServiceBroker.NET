namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class TransitionToActivityStep<TState>(SagaState targetState)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
{
    private readonly SagaState _targetState = targetState ?? throw new ArgumentNullException(nameof(targetState));

    public Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return host.TransitionToAsync(context, _targetState, cancellationToken);
    }
}
