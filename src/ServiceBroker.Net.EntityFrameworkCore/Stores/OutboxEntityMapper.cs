using System.Text.Json;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Stores;

internal static class OutboxEntityMapper
{
    internal static OutboxMessage ToEntity(OutboxMessageRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);

        return new OutboxMessage
        {
            SequenceNumber = record.SequenceNumber,
            MessageId = record.MessageId,
            OutboxId = record.OutboxId,
            InboxMessageId = record.InboxMessageId,
            InboxEndpointName = record.InboxEndpointName,
            OperationKind = record.OperationKind,
            EndpointName = record.EndpointName,
            PartitionKey = record.PartitionKey,
            PrimaryMessageType = record.PrimaryMessageType,
            MessageTypesJson = JsonSerializer.Serialize(record.MessageTypes),
            TraceParent = record.TraceParent,
            TraceState = record.TraceState,
            EnvelopeJsonUtf8 = record.EnvelopeJsonUtf8.ToArray(),
            CreatedAtUtc = ToUtcDateTime(record.CreatedAtUtc),
            DeliveredAtUtc = record.DeliveredAtUtc is { } deliveredAt ? ToUtcDateTime(deliveredAt) : null,
            LockId = record.LockId,
            LockedUntilUtc = record.LockedUntilUtc is { } lockedUntil ? ToUtcDateTime(lockedUntil) : null,
            AttemptCount = record.AttemptCount,
            NextAttemptAtUtc = record.NextAttemptAtUtc is { } nextAttemptAt ? ToUtcDateTime(nextAttemptAt) : null,
            LastError = record.LastError,
            ScheduleTokenId = record.ScheduleTokenId,
            ScheduledEnqueueTimeUtc = record.ScheduledEnqueueTimeUtc is { } scheduledAt ? ToUtcDateTime(scheduledAt) : null,
        };
    }

    internal static OutboxMessageRecord ToRecord(OutboxMessage entity)
    {
        ArgumentNullException.ThrowIfNull(entity);

        string[] messageTypes = DeserializeMessageTypes(entity.MessageTypesJson);

        return new OutboxMessageRecord(
            SequenceNumber: entity.SequenceNumber,
            MessageId: entity.MessageId,
            OutboxId: entity.OutboxId,
            InboxMessageId: entity.InboxMessageId,
            InboxEndpointName: entity.InboxEndpointName,
            OperationKind: entity.OperationKind,
            EndpointName: entity.EndpointName,
            PartitionKey: entity.PartitionKey,
            PrimaryMessageType: entity.PrimaryMessageType,
            MessageTypes: messageTypes,
            EnvelopeJsonUtf8: entity.EnvelopeJsonUtf8,
            CreatedAtUtc: ToUtcDateTimeOffset(entity.CreatedAtUtc),
            DeliveredAtUtc: entity.DeliveredAtUtc is { } deliveredAt ? ToUtcDateTimeOffset(deliveredAt) : null,
            LockId: entity.LockId,
            LockedUntilUtc: entity.LockedUntilUtc is { } lockedUntil ? ToUtcDateTimeOffset(lockedUntil) : null,
            AttemptCount: entity.AttemptCount,
            NextAttemptAtUtc: entity.NextAttemptAtUtc is { } nextAttemptAt ? ToUtcDateTimeOffset(nextAttemptAt) : null,
            LastError: entity.LastError,
            TraceParent: entity.TraceParent,
            TraceState: entity.TraceState,
            ScheduleTokenId: entity.ScheduleTokenId,
            ScheduledEnqueueTimeUtc: entity.ScheduledEnqueueTimeUtc is { } scheduledAt ? ToUtcDateTimeOffset(scheduledAt) : null);
    }

    internal static InboxState ToEntity(InboxStateRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);

        return new InboxState
        {
            Id = record.Id,
            MessageId = record.MessageId,
            EndpointName = record.EndpointName,
            ReceivedAtUtc = ToUtcDateTime(record.ReceivedAtUtc),
            ProcessedAtUtc = record.ProcessedAtUtc is { } processedAt ? ToUtcDateTime(processedAt) : null,
            LockId = record.LockId,
            ConcurrencyToken = record.ConcurrencyToken,
        };
    }

    internal static InboxStateRecord ToRecord(InboxState entity)
    {
        ArgumentNullException.ThrowIfNull(entity);

        return new InboxStateRecord(
            Id: entity.Id,
            MessageId: entity.MessageId,
            EndpointName: entity.EndpointName,
            ReceivedAtUtc: ToUtcDateTimeOffset(entity.ReceivedAtUtc),
            ProcessedAtUtc: entity.ProcessedAtUtc is { } processedAt ? ToUtcDateTimeOffset(processedAt) : null,
            LockId: entity.LockId,
            ConcurrencyToken: entity.ConcurrencyToken);
    }

    internal static DateTime ToUtcDateTime(DateTimeOffset value) =>
        DateTime.SpecifyKind(value.UtcDateTime, DateTimeKind.Utc);

    internal static DateTimeOffset ToUtcDateTimeOffset(DateTime value) =>
        new(EfCoreRelationalMetadataHelper.NormalizeUtc(value), TimeSpan.Zero);

    private static string[] DeserializeMessageTypes(string messageTypesJson)
    {
        if (string.IsNullOrWhiteSpace(messageTypesJson))
        {
            return [];
        }

        return JsonSerializer.Deserialize<string[]>(messageTypesJson) ?? [];
    }
}
