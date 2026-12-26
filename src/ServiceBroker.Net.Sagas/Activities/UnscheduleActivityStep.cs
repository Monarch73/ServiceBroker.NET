namespace ServiceBroker.Net.Sagas.Activities;

internal sealed class UnscheduleActivityStep<TState, TScheduled>(SagaSchedule<TState, TScheduled> schedule)
    : ISagaActivityStep<TState>
    where TState : class, ISagaState
    where TScheduled : class
{
    private readonly SagaSchedule<TState, TScheduled> _schedule =
        schedule ?? throw new ArgumentNullException(nameof(schedule));

    public Task ExecuteAsync(
        BehaviorContext<TState> context,
        ISagaExecutionHost<TState> host,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return host.UnscheduleAsync(context, _schedule, cancellationToken);
    }
}
