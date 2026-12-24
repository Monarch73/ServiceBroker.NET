using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Full persisted scheduled message row returned for Management API inspection.
/// </summary>
/// <param name="TokenId">Unique cancellation token identifier (UUIDv7) of the scheduled message.</param>
/// <param name="ConversationHandle">Native Service Broker dialog handle holding the timer.</param>
/// <param name="OperationKind">Whether the scheduled message performs a send or publish upon dispatch.</param>
/// <param name="TargetEndpoint">Target receive endpoint name for <see cref="ScheduledMessageOperationKind.Send"/>; <see langword="null"/> for publish.</param>
/// <param name="PartitionKey">Optional FIFO partition key associated with the scheduled message.</param>
/// <param name="MessageTypes">Logical URN message types associated with a scheduled publish.</param>
/// <param name="EnvelopeJsonUtf8">Canonical v1.0 UTF-8 JSON <c>MessageEnvelope</c> bytes.</param>
/// <param name="ScheduledEnqueueTimeUtc">Normalized UTC scheduled enqueue timestamp.</param>
/// <param name="Status">Current lifecycle status of the scheduled message.</param>
/// <param name="CreatedAtUtc">UTC timestamp when the scheduled message was inserted.</param>
/// <param name="DispatchedAtUtc">UTC timestamp when the message was dispatched, when retained after completion.</param>
public sealed record ScheduledMessageRecord(
    Guid TokenId,
    Guid ConversationHandle,
    ScheduledMessageOperationKind OperationKind,
    string? TargetEndpoint,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    DateTimeOffset ScheduledEnqueueTimeUtc,
    ScheduledMessageStatus Status,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? DispatchedAtUtc);
