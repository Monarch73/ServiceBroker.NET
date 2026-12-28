using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>Message scheduled by a client, with its routing key already reconciled.</summary>
/// <param name="TokenId">Schedule token, or <see cref="Guid.Empty"/> to generate one.</param>
/// <param name="OperationKind">Whether the message is sent or published when due.</param>
/// <param name="EndpointName">Target endpoint of a send.</param>
/// <param name="PartitionKey">Optional ordering/partition key.</param>
/// <param name="MessageTypes">Explicit message type URNs; empty to use those of the envelope.</param>
/// <param name="EnvelopeJsonUtf8">The serialized payload.</param>
/// <param name="ScheduledEnqueueTimeUtc">When the message is due.</param>
/// <param name="Envelope">Deserialized form of the payload, or <see langword="null"/> when it is not an envelope.</param>
internal sealed record DownstreamScheduleItem(
    Guid TokenId,
    ScheduledMessageOperationKind OperationKind,
    string? EndpointName,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    DateTimeOffset ScheduledEnqueueTimeUtc,
    MessageEnvelope? Envelope);
