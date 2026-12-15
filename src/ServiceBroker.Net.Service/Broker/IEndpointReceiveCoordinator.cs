namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Stream orchestration and per-endpoint poison threshold commands consumed by the gRPC transport layer.
/// </summary>
internal interface IEndpointReceiveCoordinator
{
    /// <summary>Records an endpoint's poison rollback quarantine threshold (<c>1..4</c>, strictly below SQL Server's 5-rollback limit).</summary>
    void SetPoisonRollbackThreshold(string endpointName, int threshold);

    /// <summary>Runs a single bidirectional <c>ConsumeStream</c> session for a connected <c>ServiceBroker.Net.Client</c>.</summary>
    Task RunStreamSessionAsync(IConsumeDeliverySession session, CancellationToken callCancellationToken);
}
