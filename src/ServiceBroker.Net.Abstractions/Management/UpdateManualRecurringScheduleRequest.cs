using System.Text.Json;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Management;

/// <summary>
/// Request payload for <c>PUT /api/v1/recurring/{key}</c> to update an existing manual recurring CRON schedule.
/// Leaving <paramref name="Headers"/> or <paramref name="Payload"/> as <see langword="null"/> preserves the
/// currently stored values verbatim so redacted payloads are never overwritten during partial updates.
/// </summary>
/// <param name="CronExpression">A 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.</param>
/// <param name="TimeZoneId">Optional IANA or Windows timezone identifier (defaults to <c>"UTC"</c> when omitted or blank).</param>
/// <param name="MisfirePolicy">Policy applied when a firing exceeds the misfire grace period.</param>
/// <param name="OperationKind">Whether each firing sends to a target endpoint or publishes to subscribers.</param>
/// <param name="TargetEndpoint">Target receive endpoint name for <see cref="ScheduledMessageOperationKind.Send"/>; <see langword="null"/> for publish.</param>
/// <param name="MessageType">Primary logical URN message type identifier.</param>
/// <param name="MessageTypes">Optional additional logical URN message types associated with the envelope.</param>
/// <param name="PartitionKey">Optional FIFO partition key applied to each fired message envelope.</param>
/// <param name="TimeToLiveMs">Optional per-firing time-to-live in milliseconds.</param>
/// <param name="Headers">Optional replacement headers; <see langword="null"/> preserves existing stored headers.</param>
/// <param name="Payload">Optional replacement JSON payload; <see langword="null"/> preserves existing stored payload.</param>
/// <param name="RoutingKey">Optional routing key applied to each fired message envelope; <see langword="null"/> (omitted) preserves the existing stored routing key, <c>""</c> clears it, and a non-empty value replaces it.</param>
public sealed record UpdateManualRecurringScheduleRequest(
    string CronExpression,
    string? TimeZoneId,
    RecurringMisfirePolicy MisfirePolicy,
    ScheduledMessageOperationKind OperationKind,
    string? TargetEndpoint,
    string MessageType,
    IReadOnlyList<string>? MessageTypes,
    string? PartitionKey,
    long? TimeToLiveMs,
    IReadOnlyDictionary<string, string>? Headers,
    JsonElement? Payload,
    string? RoutingKey = null);
