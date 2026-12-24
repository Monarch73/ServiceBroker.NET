using System.Text.Json;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Single scheduled message entry returned by <c>GET /api/v1/scheduled</c>.
/// <see cref="Payload"/> is strictly <see langword="null"/> unless
/// <c>ManagementOptions.EnablePayloadInspection = true</c> (<c>NFR-011</c>, <c>ADR-012</c>).
/// </summary>
/// <param name="TokenId">Unique cancellation token identifier (UUIDv7) of the scheduled message.</param>
/// <param name="MessageId">Unique envelope message identifier, when parseable.</param>
/// <param name="OperationKind">Whether the scheduled message will be sent or published upon dispatch.</param>
/// <param name="TargetEndpoint">Target receive endpoint name for <see cref="ScheduledMessageOperationKind.Send"/>; <see langword="null"/> for publish.</param>
/// <param name="PartitionKey">Optional FIFO partition key associated with the scheduled message.</param>
/// <param name="PrimaryMessageType">Primary logical URN message type, when available.</param>
/// <param name="MessageTypes">Logical URN message types associated with a scheduled publish.</param>
/// <param name="ScheduledEnqueueTimeUtc">Normalized UTC timestamp when the message is scheduled to be enqueued.</param>
/// <param name="Status">Current lifecycle status of the scheduled message.</param>
/// <param name="CreatedAtUtc">UTC timestamp when the message was scheduled.</param>
/// <param name="DispatchedAtUtc">UTC timestamp when the message was dispatched, when retained after completion.</param>
/// <param name="Headers">Optional message headers (redacted unless payload inspection is enabled).</param>
/// <param name="Payload">Optional JSON message payload (<see langword="null"/> unless payload inspection is enabled).</param>
/// <param name="PayloadRedacted"><see langword="true"/> when the payload was withheld due to redaction policy.</param>
public sealed record ScheduledMessageDto(
    Guid TokenId,
    Guid? MessageId,
    ScheduledMessageOperationKind OperationKind,
    string? TargetEndpoint,
    string? PartitionKey,
    string? PrimaryMessageType,
    IReadOnlyList<string> MessageTypes,
    DateTimeOffset ScheduledEnqueueTimeUtc,
    ScheduledMessageStatus Status,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? DispatchedAtUtc,
    IReadOnlyDictionary<string, string>? Headers,
    JsonElement? Payload,
    bool PayloadRedacted);
