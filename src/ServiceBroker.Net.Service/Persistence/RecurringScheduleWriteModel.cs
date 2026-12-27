using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Write model used when inserting or updating a row in <c>[sb].[RecurringSchedules]</c>.
/// </summary>
/// <param name="ScheduleKey">Unique URL-safe logical schedule identifier.</param>
/// <param name="ConversationHandle">Timer dialog handle, or <see langword="null"/> when paused or exhausted.</param>
/// <param name="Origin">Ownership origin persisted on insert (never mutated by <see cref="IRecurringScheduleStore.UpdateDefinitionAsync"/>).</param>
/// <param name="CronExpression">Raw CRON expression string.</param>
/// <param name="TimeZoneId">Configured IANA or Windows timezone identifier.</param>
/// <param name="MisfirePolicy">Configured misfire policy applied past the grace period.</param>
/// <param name="OperationKind">Whether each firing performs a send or multicast publish.</param>
/// <param name="TargetEndpoint">Target receive endpoint name for sends; <see langword="null"/> for publishes.</param>
/// <param name="PartitionKey">Optional FIFO partition key applied to each fired message.</param>
/// <param name="MessageTypes">Logical URN message types associated with a recurring publish.</param>
/// <param name="EnvelopeJsonUtf8">Canonical v1.0 UTF-8 JSON template <c>MessageEnvelope</c> bytes.</param>
/// <param name="TimeToLiveMs">Optional per-firing message TTL in milliseconds.</param>
/// <param name="IsPaused">Whether the schedule is paused.</param>
/// <param name="NextFireTimeUtc">Next scheduled UTC firing timestamp, or <see langword="null"/> when paused or exhausted.</param>
/// <param name="TimestampUtc">UTC timestamp persisted into <c>CreatedAtUtc</c> (on insert) and <c>UpdatedAtUtc</c>.</param>
public sealed record RecurringScheduleWriteModel(
    string ScheduleKey,
    Guid? ConversationHandle,
    RecurringScheduleOrigin Origin,
    string CronExpression,
    string TimeZoneId,
    RecurringMisfirePolicy MisfirePolicy,
    ScheduledMessageOperationKind OperationKind,
    string? TargetEndpoint,
    string? PartitionKey,
    IReadOnlyList<string>? MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    long? TimeToLiveMs,
    bool IsPaused,
    DateTime? NextFireTimeUtc,
    DateTime TimestampUtc);
