using System.Text.Json;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Single recurring CRON schedule entry returned by <c>GET /api/v1/recurring</c>.
/// <see cref="Payload"/> and sensitive headers are strictly redacted unless payload inspection is enabled
/// and the caller holds the <c>PayloadReader</c> role (<c>NFR-011</c>, <c>ADR-012</c>).
/// </summary>
/// <param name="ScheduleKey">Unique, URL-safe logical identifier of the recurring schedule.</param>
/// <param name="Origin">Ownership origin distinguishing gRPC code-owned definitions from manual operator schedules.</param>
/// <param name="CronExpression">Configured 5-field, 6-field, or <c>@</c> macro CRON expression.</param>
/// <param name="TimeZoneId">IANA or Windows timezone identifier used to evaluate the schedule.</param>
/// <param name="MisfirePolicy">Configured policy applied when a firing exceeds the misfire grace period.</param>
/// <param name="OperationKind">Whether each firing sends to a target endpoint or publishes to subscribers.</param>
/// <param name="TargetEndpoint">Target receive endpoint name for <see cref="ScheduledMessageOperationKind.Send"/>; <see langword="null"/> for publish.</param>
/// <param name="PartitionKey">Optional FIFO partition key applied to each fired message envelope.</param>
/// <param name="PrimaryMessageType">Primary logical URN message type, when available.</param>
/// <param name="MessageTypes">Logical URN message types associated with the recurring schedule.</param>
/// <param name="TimeToLiveMs">Optional per-firing time-to-live in milliseconds.</param>
/// <param name="IsPaused"><see langword="true"/> when the schedule is currently paused; otherwise <see langword="false"/>.</param>
/// <param name="NextFireTimeUtc">Next computed UTC fire timestamp, or <see langword="null"/> when paused or exhausted.</param>
/// <param name="LastFireTimeUtc">UTC timestamp of the most recent firing, if any.</param>
/// <param name="TotalFireCount">Cumulative number of times this schedule has fired.</param>
/// <param name="CreatedAtUtc">UTC timestamp when the schedule was created.</param>
/// <param name="UpdatedAtUtc">UTC timestamp when the schedule definition or state was last updated.</param>
/// <param name="Headers">Optional message headers (redacted unless payload inspection is enabled and authorized).</param>
/// <param name="Payload">Optional JSON message payload (<see langword="null"/> unless payload inspection is enabled and authorized).</param>
/// <param name="PayloadRedacted"><see langword="true"/> when the payload was withheld due to redaction policy.</param>
/// <param name="RoutingKey">Optional routing key applied to each fired message envelope.</param>
public sealed record RecurringScheduleDto(
    string ScheduleKey,
    RecurringScheduleOrigin Origin,
    string CronExpression,
    string TimeZoneId,
    RecurringMisfirePolicy MisfirePolicy,
    ScheduledMessageOperationKind OperationKind,
    string? TargetEndpoint,
    string? PartitionKey,
    string? PrimaryMessageType,
    IReadOnlyList<string> MessageTypes,
    long? TimeToLiveMs,
    bool IsPaused,
    DateTimeOffset? NextFireTimeUtc,
    DateTimeOffset? LastFireTimeUtc,
    long TotalFireCount,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    IReadOnlyDictionary<string, string>? Headers,
    JsonElement? Payload,
    bool PayloadRedacted,
    string? RoutingKey = null);
