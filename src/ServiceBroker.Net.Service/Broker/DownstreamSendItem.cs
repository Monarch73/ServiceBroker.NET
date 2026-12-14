namespace ServiceBroker.Net.Service.Broker;

internal sealed record DownstreamSendItem(
    string EndpointName,
    string? PartitionKey,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8);
