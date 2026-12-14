namespace ServiceBroker.Net.Service.Broker;

internal sealed record DeliveryAckPayload(
    string DeliveryId,
    IReadOnlyList<DownstreamSendItem> DownstreamSends,
    IReadOnlyList<DownstreamPublishItem> DownstreamPublishes,
    ReadOnlyMemory<byte> ResponseEnvelopeJsonUtf8);
