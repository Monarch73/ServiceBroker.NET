using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>Event published together with a settlement, with its routing key already reconciled.</summary>
/// <param name="MessageTypes">Explicit message type URNs; empty to use those of the envelope.</param>
/// <param name="PartitionKey">Optional ordering/partition key.</param>
/// <param name="EnvelopeJsonUtf8">The serialized payload.</param>
/// <param name="Envelope">Deserialized form of the payload, or <see langword="null"/> when it is not an envelope.</param>
internal sealed record DownstreamPublishItem(
    IReadOnlyList<string> MessageTypes,
    string? PartitionKey,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    MessageEnvelope? Envelope);
