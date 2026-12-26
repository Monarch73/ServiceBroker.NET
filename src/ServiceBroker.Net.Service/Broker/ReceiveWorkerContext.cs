using System.Collections.Concurrent;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

internal sealed record ReceiveWorkerContext(
    EndpointTopologyModel Endpoint,
    IConsumeDeliverySession Session,
    CreditWindow CreditWindow,
    ConcurrentDictionary<string, PendingDelivery> Pending,
    int MaxBatchSize,
    Action? OnAuthFault = null,
    bool AllowPipelinedBatchDelivery = false)
{
    private int _authFaulted;

    public bool IsAuthFaulted => Volatile.Read(ref _authFaulted) != 0;

    public void SignalAuthFault()
    {
        if (Interlocked.Exchange(ref _authFaulted, 1) == 0)
        {
            OnAuthFault?.Invoke();
        }
    }
}
