namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Active bidirectional consume stream abstraction enabling deterministic unit tests without network sockets.
/// </summary>
internal interface IBrokerConsumeStream : IAsyncDisposable
{
    IAsyncEnumerable<ReceivedClientDelivery> ReadDeliveriesAsync(CancellationToken cancellationToken);

    async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (ReceivedClientDelivery delivery in ReadDeliveriesAsync(cancellationToken).ConfigureAwait(false))
        {
            yield return new ConsumeServerEvent(ConsumeServerEventKind.Delivery, Delivery: delivery);
        }
    }

    Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken);
    Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken);
    Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken);
    Task SendDrainAsync(CancellationToken cancellationToken);
    Task CompleteRequestsAsync(CancellationToken cancellationToken);
}
