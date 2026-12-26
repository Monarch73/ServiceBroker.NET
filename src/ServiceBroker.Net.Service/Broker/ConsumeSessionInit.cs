using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Broker;

internal sealed record ConsumeSessionInit(
    string EndpointName,
    int InitialCredits,
    int ReceiveBatchSize,
    string ClientInstanceId,
    string ApplicationName,
    BrokerPrincipal? Principal = null,
    bool IsTemporary = false,
    bool AllowPipelinedBatchDelivery = false);
