using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Represents one event envelope inside an atomic <see cref="IBrokerMessageDispatcher.PublishBatchAsync"/> call.
/// </summary>
/// <param name="MessageTypes">The polymorphic logical message type URNs for the event.</param>
/// <param name="EnvelopeUtf8Bytes">The serialized canonical JSON envelope bytes.</param>
/// <param name="PartitionKey">Optional ordering/partition key.</param>
/// <param name="ParsedEnvelope">Optional already deserialized form of <paramref name="EnvelopeUtf8Bytes"/>, avoiding redundant parsing.</param>
public sealed record PublishBatchItem(
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeUtf8Bytes,
    string? PartitionKey = null,
    MessageEnvelope? ParsedEnvelope = null);
