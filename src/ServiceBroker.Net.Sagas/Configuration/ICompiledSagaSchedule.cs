namespace ServiceBroker.Net.Sagas.Configuration;

internal interface ICompiledSagaSchedule<TState>
    where TState : class, ISagaState
{
    string Name { get; }

    SagaEvent ReceivedEvent { get; }

    Guid? GetTokenId(TState state);

    void SetTokenId(TState state, Guid? tokenId);
}
