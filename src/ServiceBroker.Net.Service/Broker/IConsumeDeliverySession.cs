namespace ServiceBroker.Net.Service.Broker;

internal interface IConsumeDeliverySession : IDisposable
{
    ConsumeSessionInit Init { get; }

    IAsyncEnumerable<ConsumeClientEvent> ReadClientEventsAsync(CancellationToken cancellationToken);

    Task SendDeliveryAsync(DeliveredBrokerMessage delivery, CancellationToken cancellationToken);

    Task SendLeaseExtendedAsync(string deliveryId, DateTimeOffset newLeaseExpiresAt, CancellationToken cancellationToken);

    Task TrySendDrainingAsync(string reason, CancellationToken cancellationToken);
}
