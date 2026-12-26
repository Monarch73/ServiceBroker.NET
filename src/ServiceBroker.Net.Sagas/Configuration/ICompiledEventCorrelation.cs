namespace ServiceBroker.Net.Sagas.Configuration;

internal interface ICompiledEventCorrelation
{
    SagaEvent Event { get; }

    Type MessageType { get; }

    bool UsesCorrelationId { get; }

    bool HasSagaFactory { get; }

    bool InsertOnInitial { get; }

    MissingInstancePolicy MissingInstancePolicy { get; }
}
