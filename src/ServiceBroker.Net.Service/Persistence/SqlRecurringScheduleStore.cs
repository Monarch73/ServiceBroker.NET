using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IRecurringScheduleStore"/> backed by <c>[sb].[RecurringSchedules]</c>.
/// Uses <c>UPDLOCK, HOLDLOCK</c> for idempotent multi-replica upserts and strict PK-first (<c>[ScheduleKey]</c>)
/// lock ordering for timer wakeups to eliminate AB-BA deadlocks (SQL 1205).
/// </summary>
internal sealed class SqlRecurringScheduleStore : IRecurringScheduleStore
{
    private const int ScheduleKeyColumnLength = 128;
    private const int CronExpressionColumnLength = 128;
    private const int TimeZoneIdColumnLength = 128;
    private const int EndpointColumnLength = 128;
    private const int PartitionKeyColumnLength = 256;

    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlRecurringScheduleStore(IBrokerTransactionFactory transactionFactory)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
    }

    public async Task<RecurringScheduleLockedRow?> GetForUpsertLockedAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        await using var cmd = new SqlCommand(
            $"""
             SELECT
                 [ScheduleKey], [ConversationHandle], [Origin], [CronExpression], [TimeZoneId],
                 [MisfirePolicy], [OperationKind], [TargetEndpoint], [PartitionKey], [MessageTypesJson],
                 [EnvelopeJsonUtf8], [TimeToLiveMs], [IsPaused], [NextFireTimeUtc], [LastFireTimeUtc],
                 [TotalFireCount], [CreatedAtUtc]
             FROM {tableName} WITH (UPDLOCK, HOLDLOCK)
             WHERE [ScheduleKey] = @scheduleKey;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@scheduleKey", SqlDbType.NVarChar, ScheduleKeyColumnLength) { Value = scheduleKey });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await ReadLockedRowAsync(reader, cancellationToken).ConfigureAwait(false);
    }

    public async Task InsertAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        RecurringScheduleWriteModel model,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);
        string? messageTypesJson = model.MessageTypes is { Count: > 0 }
            ? JsonSerializer.Serialize(model.MessageTypes)
            : null;
        DateTime timestampUtc = EnsureUtc(model.TimestampUtc);

        await using var cmd = new SqlCommand(
            $"""
             INSERT INTO {tableName}
                 ([ScheduleKey], [ConversationHandle], [Origin], [CronExpression], [TimeZoneId],
                  [MisfirePolicy], [OperationKind], [TargetEndpoint], [PartitionKey], [MessageTypesJson],
                  [EnvelopeJsonUtf8], [TimeToLiveMs], [IsPaused], [NextFireTimeUtc], [LastFireTimeUtc],
                  [TotalFireCount], [CreatedAtUtc], [UpdatedAtUtc])
             VALUES
                 (@scheduleKey, @conversationHandle, @origin, @cronExpression, @timeZoneId,
                  @misfirePolicy, @operationKind, @targetEndpoint, @partitionKey, @messageTypesJson,
                  @envelopeJsonUtf8, @timeToLiveMs, @isPaused, @nextFireTimeUtc, NULL,
                  0, @createdAtUtc, @updatedAtUtc);
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        AddWriteParameters(cmd, model, messageTypesJson);
        cmd.Parameters.Add(new SqlParameter("@origin", SqlDbType.TinyInt) { Value = (byte)model.Origin });
        cmd.Parameters.Add(new SqlParameter("@createdAtUtc", SqlDbType.DateTime2, 3) { Value = timestampUtc });
        cmd.Parameters.Add(new SqlParameter("@updatedAtUtc", SqlDbType.DateTime2, 3) { Value = timestampUtc });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task UpdateDefinitionAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        RecurringScheduleWriteModel model,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);
        string? messageTypesJson = model.MessageTypes is { Count: > 0 }
            ? JsonSerializer.Serialize(model.MessageTypes)
            : null;

        // Intentionally never modifies [Origin]; ownership origin is immutable after insert.
        await using var cmd = new SqlCommand(
            $"""
             UPDATE {tableName}
             SET [ConversationHandle] = @conversationHandle,
                 [CronExpression]     = @cronExpression,
                 [TimeZoneId]         = @timeZoneId,
                 [MisfirePolicy]      = @misfirePolicy,
                 [OperationKind]      = @operationKind,
                 [TargetEndpoint]     = @targetEndpoint,
                 [PartitionKey]       = @partitionKey,
                 [MessageTypesJson]   = @messageTypesJson,
                 [EnvelopeJsonUtf8]   = @envelopeJsonUtf8,
                 [TimeToLiveMs]       = @timeToLiveMs,
                 [IsPaused]           = @isPaused,
                 [NextFireTimeUtc]    = @nextFireTimeUtc,
                 [UpdatedAtUtc]       = @updatedAtUtc
             WHERE [ScheduleKey] = @scheduleKey;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        AddWriteParameters(cmd, model, messageTypesJson);
        cmd.Parameters.Add(new SqlParameter("@updatedAtUtc", SqlDbType.DateTime2, 3) { Value = EnsureUtc(model.TimestampUtc) });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<RecurringScheduleLockedRow?> TryLockByConversationHandleAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        // Strict PK-first lock order: resolve [ScheduleKey] via short lookup, then acquire UPDLOCK, ROWLOCK by PK.
        await using var cmd = new SqlCommand(
            $"""
             DECLARE @key NVARCHAR(128);
             SELECT @key = [ScheduleKey]
             FROM {tableName}
             WHERE [ConversationHandle] = @handle;

             IF @key IS NOT NULL
             BEGIN
                 SELECT
                     [ScheduleKey], [ConversationHandle], [Origin], [CronExpression], [TimeZoneId],
                     [MisfirePolicy], [OperationKind], [TargetEndpoint], [PartitionKey], [MessageTypesJson],
                     [EnvelopeJsonUtf8], [TimeToLiveMs], [IsPaused], [NextFireTimeUtc], [LastFireTimeUtc],
                     [TotalFireCount], [CreatedAtUtc]
                 FROM {tableName} WITH (UPDLOCK, ROWLOCK)
                 WHERE [ScheduleKey] = @key AND [ConversationHandle] = @handle;
             END;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await ReadLockedRowAsync(reader, cancellationToken).ConfigureAwait(false);
    }

    public async Task<RecurringScheduleLockedRow?> TryLockByKeyAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        await using var cmd = new SqlCommand(
            $"""
             SELECT
                 [ScheduleKey], [ConversationHandle], [Origin], [CronExpression], [TimeZoneId],
                 [MisfirePolicy], [OperationKind], [TargetEndpoint], [PartitionKey], [MessageTypesJson],
                 [EnvelopeJsonUtf8], [TimeToLiveMs], [IsPaused], [NextFireTimeUtc], [LastFireTimeUtc],
                 [TotalFireCount], [CreatedAtUtc]
             FROM {tableName} WITH (UPDLOCK, ROWLOCK)
             WHERE [ScheduleKey] = @scheduleKey;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@scheduleKey", SqlDbType.NVarChar, ScheduleKeyColumnLength) { Value = scheduleKey });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await ReadLockedRowAsync(reader, cancellationToken).ConfigureAwait(false);
    }

    public async Task RecordFireAndRearmAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        Guid? conversationHandle,
        DateTime? nextFireTimeUtc,
        DateTime? lastFireTimeUtc,
        bool incrementFireCount,
        DateTime updatedAtUtc,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        await using var cmd = new SqlCommand(
            $"""
             UPDATE {tableName}
             SET [ConversationHandle] = @conversationHandle,
                 [NextFireTimeUtc]    = @nextFireTimeUtc,
                 [LastFireTimeUtc]    = COALESCE(@lastFireTimeUtc, [LastFireTimeUtc]),
                 [TotalFireCount]     = [TotalFireCount] + @fireDelta,
                 [UpdatedAtUtc]       = @updatedAtUtc
             WHERE [ScheduleKey] = @scheduleKey;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@scheduleKey", SqlDbType.NVarChar, ScheduleKeyColumnLength) { Value = scheduleKey });
        cmd.Parameters.Add(new SqlParameter("@conversationHandle", SqlDbType.UniqueIdentifier) { Value = (object?)conversationHandle ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@nextFireTimeUtc", SqlDbType.DateTime2, 3) { Value = nextFireTimeUtc.HasValue ? EnsureUtc(nextFireTimeUtc.Value) : DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@lastFireTimeUtc", SqlDbType.DateTime2, 3) { Value = lastFireTimeUtc.HasValue ? EnsureUtc(lastFireTimeUtc.Value) : DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@fireDelta", SqlDbType.BigInt) { Value = incrementFireCount ? 1L : 0L });
        cmd.Parameters.Add(new SqlParameter("@updatedAtUtc", SqlDbType.DateTime2, 3) { Value = EnsureUtc(updatedAtUtc) });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task SetPausedStateAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        bool isPaused,
        Guid? conversationHandle,
        DateTime? nextFireTimeUtc,
        DateTime updatedAtUtc,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        await using var cmd = new SqlCommand(
            $"""
             UPDATE {tableName}
             SET [IsPaused]           = @isPaused,
                 [ConversationHandle] = @conversationHandle,
                 [NextFireTimeUtc]    = @nextFireTimeUtc,
                 [UpdatedAtUtc]       = @updatedAtUtc
             WHERE [ScheduleKey] = @scheduleKey;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@scheduleKey", SqlDbType.NVarChar, ScheduleKeyColumnLength) { Value = scheduleKey });
        cmd.Parameters.Add(new SqlParameter("@isPaused", SqlDbType.Bit) { Value = isPaused });
        cmd.Parameters.Add(new SqlParameter("@conversationHandle", SqlDbType.UniqueIdentifier) { Value = (object?)conversationHandle ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@nextFireTimeUtc", SqlDbType.DateTime2, 3) { Value = nextFireTimeUtc.HasValue ? EnsureUtc(nextFireTimeUtc.Value) : DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@updatedAtUtc", SqlDbType.DateTime2, 3) { Value = EnsureUtc(updatedAtUtc) });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<(bool Deleted, Guid? OldConversationHandle)> DeleteAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        await using var cmd = new SqlCommand(
            $"""
             DELETE FROM {tableName}
             OUTPUT DELETED.[ConversationHandle]
             WHERE [ScheduleKey] = @scheduleKey;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@scheduleKey", SqlDbType.NVarChar, ScheduleKeyColumnLength) { Value = scheduleKey });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return (false, null);
        }

        Guid? oldHandle = await reader.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false)
            ? null
            : reader.GetGuid(0);
        return (true, oldHandle);
    }

    public Task<IReadOnlyList<string>> ListActiveKeysWithNullHandleAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<string>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var keys = new List<string>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT [ScheduleKey]
                     FROM {tableName}
                     WHERE [IsPaused] = 0 AND [ConversationHandle] IS NULL
                     ORDER BY [ScheduleKey] ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    keys.Add(reader.GetString(0));
                }

                return keys;
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<RecurringScheduleRecord>> ListAsync(
        string schemaName,
        int maxCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<RecurringScheduleRecord>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var records = new List<RecurringScheduleRecord>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT TOP (@maxCount)
                         [ScheduleKey], [ConversationHandle], [Origin], [CronExpression], [TimeZoneId],
                         [MisfirePolicy], [OperationKind], [TargetEndpoint], [PartitionKey], [MessageTypesJson],
                         [EnvelopeJsonUtf8], [TimeToLiveMs], [IsPaused], [NextFireTimeUtc], [LastFireTimeUtc],
                         [TotalFireCount], [CreatedAtUtc], [UpdatedAtUtc]
                     FROM {tableName}
                     ORDER BY [IsPaused] ASC, [NextFireTimeUtc] ASC, [ScheduleKey] ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@maxCount", SqlDbType.Int) { Value = maxCount });

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    records.Add(await ReadRecordAsync(reader, ct).ConfigureAwait(false));
                }

                return records;
            },
            cancellationToken);
    }

    public Task<RecurringScheduleCounts> GetCountsAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     SELECT
                         COUNT_BIG(*) AS TotalCount,
                         COALESCE(SUM(CASE WHEN [IsPaused] = 0 THEN CAST(1 AS BIGINT) ELSE CAST(0 AS BIGINT) END), CAST(0 AS BIGINT)) AS ActiveCount,
                         COALESCE(SUM(CASE WHEN [IsPaused] = 1 THEN CAST(1 AS BIGINT) ELSE CAST(0 AS BIGINT) END), CAST(0 AS BIGINT)) AS PausedCount
                     FROM {tableName};
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    return new RecurringScheduleCounts(0, 0, 0);
                }

                long total = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
                long active = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                long paused = Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
                return new RecurringScheduleCounts(total, active, paused);
            },
            cancellationToken);
    }

    private static void AddWriteParameters(SqlCommand cmd, RecurringScheduleWriteModel model, string? messageTypesJson)
    {
        cmd.Parameters.Add(new SqlParameter("@scheduleKey", SqlDbType.NVarChar, ScheduleKeyColumnLength) { Value = model.ScheduleKey });
        cmd.Parameters.Add(new SqlParameter("@conversationHandle", SqlDbType.UniqueIdentifier) { Value = (object?)model.ConversationHandle ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@cronExpression", SqlDbType.NVarChar, CronExpressionColumnLength) { Value = model.CronExpression });
        cmd.Parameters.Add(new SqlParameter("@timeZoneId", SqlDbType.NVarChar, TimeZoneIdColumnLength) { Value = model.TimeZoneId });
        cmd.Parameters.Add(new SqlParameter("@misfirePolicy", SqlDbType.TinyInt) { Value = (byte)model.MisfirePolicy });
        cmd.Parameters.Add(new SqlParameter("@operationKind", SqlDbType.TinyInt) { Value = (byte)model.OperationKind });
        cmd.Parameters.Add(new SqlParameter("@targetEndpoint", SqlDbType.NVarChar, EndpointColumnLength) { Value = (object?)model.TargetEndpoint ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@partitionKey", SqlDbType.NVarChar, PartitionKeyColumnLength) { Value = (object?)model.PartitionKey ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@messageTypesJson", SqlDbType.NVarChar, -1) { Value = (object?)messageTypesJson ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@envelopeJsonUtf8", SqlDbType.VarBinary, -1) { Value = model.EnvelopeJsonUtf8.ToArray() });
        cmd.Parameters.Add(new SqlParameter("@timeToLiveMs", SqlDbType.BigInt) { Value = (object?)model.TimeToLiveMs ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@isPaused", SqlDbType.Bit) { Value = model.IsPaused });
        cmd.Parameters.Add(new SqlParameter("@nextFireTimeUtc", SqlDbType.DateTime2, 3) { Value = model.NextFireTimeUtc.HasValue ? EnsureUtc(model.NextFireTimeUtc.Value) : DBNull.Value });
    }

    private static async Task<RecurringScheduleLockedRow> ReadLockedRowAsync(
        SqlDataReader reader,
        CancellationToken cancellationToken)
    {
        string scheduleKey = reader.GetString(0);
        Guid? conversationHandle = await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) ? null : reader.GetGuid(1);
        var origin = (RecurringScheduleOrigin)reader.GetByte(2);
        string cronExpression = reader.GetString(3);
        string timeZoneId = reader.GetString(4);
        var misfirePolicy = (RecurringMisfirePolicy)reader.GetByte(5);
        var operationKind = (ScheduledMessageOperationKind)reader.GetByte(6);
        string? targetEndpoint = await reader.IsDBNullAsync(7, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(7);
        string? partitionKey = await reader.IsDBNullAsync(8, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(8);
        string? messageTypesJson = await reader.IsDBNullAsync(9, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(9);
        byte[] envelopeBytes = reader.GetFieldValue<byte[]>(10);
        long? timeToLiveMs = await reader.IsDBNullAsync(11, cancellationToken).ConfigureAwait(false) ? null : reader.GetInt64(11);
        bool isPaused = reader.GetBoolean(12);
        DateTime? nextFireUtc = await reader.IsDBNullAsync(13, cancellationToken).ConfigureAwait(false) ? null : reader.GetDateTime(13);
        DateTime? lastFireUtc = await reader.IsDBNullAsync(14, cancellationToken).ConfigureAwait(false) ? null : reader.GetDateTime(14);
        long totalFireCount = reader.GetInt64(15);
        DateTime createdAtUtc = reader.GetDateTime(16);

        return new RecurringScheduleLockedRow(
            scheduleKey,
            conversationHandle,
            origin,
            cronExpression,
            timeZoneId,
            misfirePolicy,
            operationKind,
            targetEndpoint,
            partitionKey,
            DeserializeMessageTypes(messageTypesJson),
            envelopeBytes,
            timeToLiveMs,
            isPaused,
            nextFireUtc.HasValue ? ToUtcOffset(nextFireUtc.Value) : null,
            lastFireUtc.HasValue ? ToUtcOffset(lastFireUtc.Value) : null,
            totalFireCount,
            ToUtcOffset(createdAtUtc));
    }

    private static async Task<RecurringScheduleRecord> ReadRecordAsync(
        SqlDataReader reader,
        CancellationToken cancellationToken)
    {
        string scheduleKey = reader.GetString(0);
        Guid? conversationHandle = await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) ? null : reader.GetGuid(1);
        var origin = (RecurringScheduleOrigin)reader.GetByte(2);
        string cronExpression = reader.GetString(3);
        string timeZoneId = reader.GetString(4);
        var misfirePolicy = (RecurringMisfirePolicy)reader.GetByte(5);
        var operationKind = (ScheduledMessageOperationKind)reader.GetByte(6);
        string? targetEndpoint = await reader.IsDBNullAsync(7, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(7);
        string? partitionKey = await reader.IsDBNullAsync(8, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(8);
        string? messageTypesJson = await reader.IsDBNullAsync(9, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(9);
        byte[] envelopeBytes = reader.GetFieldValue<byte[]>(10);
        long? timeToLiveMs = await reader.IsDBNullAsync(11, cancellationToken).ConfigureAwait(false) ? null : reader.GetInt64(11);
        bool isPaused = reader.GetBoolean(12);
        DateTime? nextFireUtc = await reader.IsDBNullAsync(13, cancellationToken).ConfigureAwait(false) ? null : reader.GetDateTime(13);
        DateTime? lastFireUtc = await reader.IsDBNullAsync(14, cancellationToken).ConfigureAwait(false) ? null : reader.GetDateTime(14);
        long totalFireCount = reader.GetInt64(15);
        DateTime createdAtUtc = reader.GetDateTime(16);
        DateTime updatedAtUtc = reader.GetDateTime(17);

        return new RecurringScheduleRecord(
            scheduleKey,
            conversationHandle,
            origin,
            cronExpression,
            timeZoneId,
            misfirePolicy,
            operationKind,
            targetEndpoint,
            partitionKey,
            DeserializeMessageTypes(messageTypesJson),
            envelopeBytes,
            timeToLiveMs,
            isPaused,
            nextFireUtc.HasValue ? ToUtcOffset(nextFireUtc.Value) : null,
            lastFireUtc.HasValue ? ToUtcOffset(lastFireUtc.Value) : null,
            totalFireCount,
            ToUtcOffset(createdAtUtc),
            ToUtcOffset(updatedAtUtc));
    }

    private static string[] DeserializeMessageTypes(string? messageTypesJson)
    {
        if (string.IsNullOrWhiteSpace(messageTypesJson))
        {
            return [];
        }

        return JsonSerializer.Deserialize<string[]>(messageTypesJson) ?? [];
    }

    private static DateTime EnsureUtc(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private static DateTimeOffset ToUtcOffset(DateTime value) =>
        new(DateTime.SpecifyKind(value, DateTimeKind.Utc), TimeSpan.Zero);
}
