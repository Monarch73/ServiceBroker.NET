using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Command describing a message to schedule for future delivery via native SQL Server <c>BEGIN CONVERSATION TIMER</c>.
/// </summary>
/// <param name="TokenId">Optional caller-supplied cancellation token identifier (UUIDv7). When <see cref="Guid.Empty"/>, one is generated.</param>
/// <param name="OperationKind">Whether to perform a point-to-point send or multicast publish when the timer fires.</param>
/// <param name="EndpointName">Target logical endpoint slug for <see cref="ScheduledMessageOperationKind.Send"/>; <see langword="null"/> for publish.</param>
/// <param name="PartitionKey">Optional FIFO partition key for dialog slot affinity.</param>
/// <param name="MessageTypes">Logical URN message types for <see cref="ScheduledMessageOperationKind.Publish"/>.</param>
/// <param name="EnvelopeJsonUtf8">Canonical v1.0 UTF-8 JSON <c>MessageEnvelope</c> bytes.</param>
/// <param name="ScheduledEnqueueTimeUtc">Desired enqueue timestamp (normalized to UTC).</param>
/// <param name="ParsedEnvelope">Optional already deserialized form of <paramref name="EnvelopeJsonUtf8"/>, which avoids parsing it again.</param>
public sealed record ScheduleMessageCommand(
    Guid TokenId,
    ScheduledMessageOperationKind OperationKind,
    string? EndpointName,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    DateTimeOffset ScheduledEnqueueTimeUtc,
    MessageEnvelope? ParsedEnvelope = null);
