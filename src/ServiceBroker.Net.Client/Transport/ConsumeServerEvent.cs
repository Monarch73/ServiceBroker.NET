namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Server frame event yielded from the bidirectional gRPC <c>ConsumeStream</c>.
/// </summary>
internal sealed record ConsumeServerEvent(
    ConsumeServerEventKind Kind,
    ReceivedClientDelivery? Delivery = null,
    string? DrainingReason = null,
    string? DeliveryId = null,
    DateTimeOffset? NewLeaseExpiresAt = null);
