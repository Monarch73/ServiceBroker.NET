namespace ServiceBroker.Net.Sagas.Activities;

internal interface IActivityStepSource<TState>
    where TState : class, ISagaState
{
    IReadOnlyList<ISagaActivityStep<TState>> Steps { get; }
}
