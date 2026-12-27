using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Command payload for creating or updating a recurring CRON schedule.
/// </summary>
/// <param name="ScheduleKey">Unique URL-safe logical schedule identifier.</param>
/// <param name="CronExpression">A 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.</param>
/// <param name="TimeZoneId">IANA or Windows timezone identifier used to evaluate occurrences.</param>
/// <param name="MisfirePolicy">Policy applied when a firing exceeds the configured misfire grace period.</param>
/// <param name="OperationKind">Whether each firing sends to an endpoint or publishes to subscribers.</param>
/// <param name="EndpointName">Target receive endpoint name for sends; <see langword="null"/> for publishes.</param>
/// <param name="PartitionKey">Optional FIFO partition key applied to each fired message.</param>
/// <param name="MessageTypes">Logical URN message types associated with a recurring publish.</param>
/// <param name="EnvelopeJsonUtf8">Canonical v1.0 UTF-8 JSON template <c>MessageEnvelope</c> bytes.</param>
/// <param name="TimeToLiveMs">Optional per-firing message TTL in milliseconds.</param>
/// <param name="Origin">Ownership origin of the schedule (defaults to <see cref="RecurringScheduleOrigin.Grpc"/>).</param>
public sealed record UpsertRecurringScheduleCommand(
    string ScheduleKey,
    string CronExpression,
    string TimeZoneId,
    RecurringMisfirePolicy MisfirePolicy,
    ScheduledMessageOperationKind OperationKind,
    string? EndpointName,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    long? TimeToLiveMs = null,
    RecurringScheduleOrigin Origin = RecurringScheduleOrigin.Grpc);
