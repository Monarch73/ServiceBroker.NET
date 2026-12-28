using System.Text.Json;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Command payload for updating an existing <see cref="RecurringScheduleOrigin.Manual"/> recurring CRON schedule.
/// </summary>
/// <param name="ScheduleKey">Unique URL-safe logical schedule identifier.</param>
/// <param name="CronExpression">A 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.</param>
/// <param name="TimeZoneId">IANA or Windows timezone identifier used to evaluate occurrences.</param>
/// <param name="MisfirePolicy">Policy applied when a firing exceeds the configured misfire grace period.</param>
/// <param name="OperationKind">Whether each firing sends to an endpoint or publishes to subscribers.</param>
/// <param name="EndpointName">Target receive endpoint name for sends; <see langword="null"/> for publishes.</param>
/// <param name="PartitionKey">Optional FIFO partition key applied to each fired message.</param>
/// <param name="MessageType">Optional updated primary logical URN message type identifier.</param>
/// <param name="MessageTypes">Logical URN message types associated with a recurring publish or envelope.</param>
/// <param name="TimeToLiveMs">Optional per-firing message TTL in milliseconds.</param>
/// <param name="HasPayloadUpdate">When <see langword="true"/>, replaces stored payload with <paramref name="Payload"/>; otherwise preserves existing payload.</param>
/// <param name="Payload">Replacement JSON payload when <paramref name="HasPayloadUpdate"/> is <see langword="true"/>.</param>
/// <param name="HasHeadersUpdate">When <see langword="true"/>, replaces stored headers with <paramref name="Headers"/>; otherwise preserves existing headers.</param>
/// <param name="Headers">Replacement headers when <paramref name="HasHeadersUpdate"/> is <see langword="true"/>.</param>
/// <param name="RoutingKey">Optional routing key applied to each fired message envelope when <paramref name="HasRoutingKeyUpdate"/> is <see langword="true"/>; <see langword="null"/> clears any previously configured routing key.</param>
/// <param name="HasRoutingKeyUpdate">When <see langword="true"/>, replaces or clears the stored routing key using <paramref name="RoutingKey"/>; otherwise preserves the existing routing key.</param>
public sealed record UpdateManualRecurringScheduleCommand(
    string ScheduleKey,
    string CronExpression,
    string TimeZoneId,
    RecurringMisfirePolicy MisfirePolicy,
    ScheduledMessageOperationKind OperationKind,
    string? EndpointName,
    string? PartitionKey,
    string? MessageType,
    IReadOnlyList<string> MessageTypes,
    long? TimeToLiveMs,
    bool HasPayloadUpdate,
    JsonElement? Payload,
    bool HasHeadersUpdate,
    IReadOnlyDictionary<string, string>? Headers,
    string? RoutingKey = null,
    bool HasRoutingKeyUpdate = false);
