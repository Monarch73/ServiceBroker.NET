namespace ServiceBroker.Net.Service.Broker;

internal sealed record ConsumeSessionInit(
    string EndpointName,
    int InitialCredits,
    int ReceiveBatchSize,
    string ClientInstanceId,
    string ApplicationName);
