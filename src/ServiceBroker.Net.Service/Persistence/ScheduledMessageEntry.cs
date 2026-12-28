using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Claimed scheduled message payload returned when a <c>DialogTimer</c> fires for dispatch.
/// </summary>
/// <param name="TokenId">Unique cancellation token identifier (UUIDv7) of the scheduled message.</param>
/// <param name="OperationKind">Whether to dispatch as a point-to-point send or multicast publish.</param>
/// <param name="TargetEndpoint">Target receive endpoint name for <see cref="ScheduledMessageOperationKind.Send"/>; <see langword="null"/> for publish.</param>
/// <param name="PartitionKey">Optional FIFO partition key associated with the scheduled message.</param>
/// <param name="MessageTypes">Logical URN message types associated with a scheduled publish.</param>
/// <param name="EnvelopeJsonUtf8">Canonical v1.0 UTF-8 JSON <c>MessageEnvelope</c> bytes.</param>
/// <param name="ScheduledEnqueueTimeUtc">Normalized UTC scheduled enqueue timestamp.</param>
/// <param name="ConversationHandle">SQL Server conversation handle of the timer dialog associated with this scheduled message.</param>
/// <param name="CreatedAtUtc">Normalized UTC timestamp when the scheduled message row was originally inserted.</param>
public sealed record ScheduledMessageEntry(
    Guid TokenId,
    ScheduledMessageOperationKind OperationKind,
    string? TargetEndpoint,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    DateTimeOffset ScheduledEnqueueTimeUtc,
    Guid ConversationHandle = default,
    DateTimeOffset CreatedAtUtc = default);
