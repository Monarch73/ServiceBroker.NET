namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class CompiledSagaSchedule<TState, TMessage>(SagaSchedule<TState, TMessage> schedule)
    : ICompiledSagaSchedule<TState>
    where TState : class, ISagaState
    where TMessage : class
{
    public SagaSchedule<TState, TMessage> Schedule { get; } = schedule;

    public string Name => Schedule.Name;

    public SagaEvent ReceivedEvent => Schedule.Received;

    public Guid? GetTokenId(TState state) =>
        Schedule.GetTokenId is { } getter ? getter(state) : null;

    public void SetTokenId(TState state, Guid? tokenId) =>
        Schedule.SetTokenId?.Invoke(state, tokenId);
}
