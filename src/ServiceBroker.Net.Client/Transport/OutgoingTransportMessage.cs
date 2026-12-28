namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Outgoing command/event envelope ready for transport submission or atomic <c>DeliveryAck</c> piggybacking.
/// </summary>
internal sealed record OutgoingTransportMessage(
    string EndpointName,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    string? RoutingKey = null);
