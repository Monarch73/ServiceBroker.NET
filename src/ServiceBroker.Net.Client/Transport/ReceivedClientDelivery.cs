using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Incoming delivery received over the gRPC <c>ConsumeStream</c>.
/// </summary>
internal sealed record ReceivedClientDelivery(
    string DeliveryId,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    ServiceBrokerReceiveInfo BrokerInfo,
    bool ExpectsResponse);
