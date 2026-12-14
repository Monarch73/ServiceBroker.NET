using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

internal interface IReceiveCoordinatorCallbacks
{
    TopologyModel CurrentModel { get; }

    string CurrentSchemaName { get; }

    Task WaitForGlobalWorkerSlotAsync(CancellationToken cancellationToken);

    void ReleaseGlobalWorkerSlot();

    void IncrementActiveSqlWorker(string endpointName);

    void DecrementActiveSqlWorker(string endpointName);

    void IncrementSqlReceiveRoundTrip();

    void IncrementReceiveBatchCount(string endpointName);

    int GetPoisonRollbackThreshold(string endpointName);

    void MarkQueueDisabled(string endpointName, DateTimeOffset detectedAtUtc);

    void ClearQueueDisabledState(string endpointName);

    void IncrementLeaseExpiration();

    void IncrementQuarantinedPoison();

    string ResolveTargetServiceUri(string endpointName);
}
