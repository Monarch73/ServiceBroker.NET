using System.Collections.Concurrent;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

internal sealed record ReceiveWorkerContext(
    EndpointTopologyModel Endpoint,
    IConsumeDeliverySession Session,
    CreditWindow CreditWindow,
    ConcurrentDictionary<string, PendingDelivery> Pending,
    int MaxBatchSize);
