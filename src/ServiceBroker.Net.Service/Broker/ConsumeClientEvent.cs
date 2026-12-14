namespace ServiceBroker.Net.Service.Broker;

internal sealed record ConsumeClientEvent(
    ConsumeClientEventKind Kind,
    int AdditionalCredits = 0,
    string DeliveryId = "",
    DeliveryAckPayload? Ack = null,
    DeliveryNackPayload? Nack = null);
