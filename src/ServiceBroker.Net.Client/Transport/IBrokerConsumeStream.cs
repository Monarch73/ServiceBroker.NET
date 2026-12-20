namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Active bidirectional consume stream abstraction enabling deterministic unit tests without network sockets.
/// </summary>
internal interface IBrokerConsumeStream : IAsyncDisposable
{
    IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(CancellationToken cancellationToken);
    Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken);
    Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken);
    Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken);
    Task SendDrainAsync(CancellationToken cancellationToken);
    Task CompleteRequestsAsync(CancellationToken cancellationToken);
}
