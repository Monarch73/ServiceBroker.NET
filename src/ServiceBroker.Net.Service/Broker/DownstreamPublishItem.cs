namespace ServiceBroker.Net.Service.Broker;

internal sealed record DownstreamPublishItem(
    IReadOnlyList<string> MessageTypes,
    string? PartitionKey,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8);
