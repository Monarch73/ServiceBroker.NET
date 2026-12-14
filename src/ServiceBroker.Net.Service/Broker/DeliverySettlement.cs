namespace ServiceBroker.Net.Service.Broker;

internal sealed record DeliverySettlement(
    SettlementKind Kind,
    DeliveryAckPayload? Ack = null,
    DeliveryNackPayload? Nack = null);
