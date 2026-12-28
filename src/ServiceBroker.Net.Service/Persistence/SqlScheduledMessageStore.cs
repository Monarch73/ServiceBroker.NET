using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IScheduledMessageStore"/> backed by <c>[sb].[ScheduledMessages]</c>.
/// Enforces strict PK-first (<c>[TokenId]</c>) lock ordering in both claim and cancel operations
/// to prevent lock-order inversion deadlocks (SQL 1205).
/// </summary>
internal sealed class SqlScheduledMessageStore : IScheduledMessageStore
{
    private const int EndpointColumnLength = 128;
    private const int PartitionKeyColumnLength = 256;

    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlScheduledMessageStore(IBrokerTransactionFactory transactionFactory)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
    }

    public async Task InsertAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid tokenId,
        Guid conversationHandle,
        ScheduledMessageOperationKind operationKind,
        string? targetEndpoint,
        string? partitionKey,
        IReadOnlyList<string>? messageTypes,
        ReadOnlyMemory<byte> envelopeJsonUtf8,
        DateTime scheduledEnqueueTimeUtc,
        DateTime createdAtUtc,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);
        string? messageTypesJson = messageTypes is { Count: > 0 }
            ? JsonSerializer.Serialize(messageTypes)
            : null;

        await using var cmd = new SqlCommand(
            $"""
             INSERT INTO {tableName}
                 ([TokenId], [ConversationHandle], [OperationKind], [TargetEndpoint], [PartitionKey],
                  [MessageTypesJson], [EnvelopeJsonUtf8], [ScheduledEnqueueTimeUtc], [Status], [CreatedAtUtc])
             VALUES
                 (@tokenId, @conversationHandle, @operationKind, @targetEndpoint, @partitionKey,
                  @messageTypesJson, @envelopeJsonUtf8, @scheduledEnqueueTimeUtc, @status, @createdAtUtc);
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@tokenId", SqlDbType.UniqueIdentifier) { Value = tokenId });
        cmd.Parameters.Add(new SqlParameter("@conversationHandle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
        cmd.Parameters.Add(new SqlParameter("@operationKind", SqlDbType.TinyInt) { Value = (byte)operationKind });
        cmd.Parameters.Add(new SqlParameter("@targetEndpoint", SqlDbType.NVarChar, EndpointColumnLength) { Value = (object?)targetEndpoint ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@partitionKey", SqlDbType.NVarChar, PartitionKeyColumnLength) { Value = (object?)partitionKey ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@messageTypesJson", SqlDbType.NVarChar, -1) { Value = (object?)messageTypesJson ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@envelopeJsonUtf8", SqlDbType.VarBinary, -1) { Value = envelopeJsonUtf8.ToArray() });
        cmd.Parameters.Add(new SqlParameter("@scheduledEnqueueTimeUtc", SqlDbType.DateTime2, 3) { Value = DateTime.SpecifyKind(scheduledEnqueueTimeUtc, DateTimeKind.Utc) });
        cmd.Parameters.Add(new SqlParameter("@status", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Pending });
        cmd.Parameters.Add(new SqlParameter("@createdAtUtc", SqlDbType.DateTime2, 3) { Value = DateTime.SpecifyKind(createdAtUtc, DateTimeKind.Utc) });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<ScheduledMessageEntry?> ClaimForDispatchAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        bool deleteOnCompletion,
        DateTime dispatchedAtUtc,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);

        // Strict PK-first lock order: resolve [TokenId] via short READ COMMITTED lookup before mutating by clustered PK.
        string mutationSql = deleteOnCompletion
            ? $"""
               DELETE FROM {tableName}
               OUTPUT DELETED.[TokenId], DELETED.[OperationKind], DELETED.[TargetEndpoint],
                      DELETED.[PartitionKey], DELETED.[MessageTypesJson], DELETED.[EnvelopeJsonUtf8],
                      DELETED.[ScheduledEnqueueTimeUtc], DELETED.[ConversationHandle], DELETED.[CreatedAtUtc]
               WHERE [TokenId] = @tokenId AND [Status] = @pendingStatus;
               """
            : $"""
               UPDATE {tableName}
               SET [Status] = @dispatchedStatus, [DispatchedAtUtc] = @dispatchedAtUtc
               OUTPUT INSERTED.[TokenId], INSERTED.[OperationKind], INSERTED.[TargetEndpoint],
                      INSERTED.[PartitionKey], INSERTED.[MessageTypesJson], INSERTED.[EnvelopeJsonUtf8],
                      INSERTED.[ScheduledEnqueueTimeUtc], INSERTED.[ConversationHandle], INSERTED.[CreatedAtUtc]
               WHERE [TokenId] = @tokenId AND [Status] = @pendingStatus;
               """;

        await using var cmd = new SqlCommand(
            $"""
             DECLARE @tokenId UNIQUEIDENTIFIER;
             SELECT @tokenId = [TokenId]
             FROM {tableName}
             WHERE [ConversationHandle] = @handle AND [Status] = @pendingStatus;

             IF @tokenId IS NOT NULL
             BEGIN
                 {mutationSql}
             END;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
        cmd.Parameters.Add(new SqlParameter("@pendingStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Pending });
        if (!deleteOnCompletion)
        {
            cmd.Parameters.Add(new SqlParameter("@dispatchedStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Dispatched });
            cmd.Parameters.Add(new SqlParameter("@dispatchedAtUtc", SqlDbType.DateTime2, 3) { Value = DateTime.SpecifyKind(dispatchedAtUtc, DateTimeKind.Utc) });
        }

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await ReadEntryAsync(reader, cancellationToken).ConfigureAwait(false);
    }

    public async Task<Guid?> CancelAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid tokenId,
        bool deleteOnCompletion,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);

        string sql = deleteOnCompletion
            ? $"""
               DELETE FROM {tableName}
               OUTPUT DELETED.[ConversationHandle]
               WHERE [TokenId] = @tokenId AND [Status] = @pendingStatus;
               """
            : $"""
               UPDATE {tableName}
               SET [Status] = @cancelledStatus
               OUTPUT INSERTED.[ConversationHandle]
               WHERE [TokenId] = @tokenId AND [Status] = @pendingStatus;
               """;

        await using var cmd = new SqlCommand(sql, sqlTx.Connection, sqlTx.Transaction);
        cmd.Parameters.Add(new SqlParameter("@tokenId", SqlDbType.UniqueIdentifier) { Value = tokenId });
        cmd.Parameters.Add(new SqlParameter("@pendingStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Pending });
        if (!deleteOnCompletion)
        {
            cmd.Parameters.Add(new SqlParameter("@cancelledStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Cancelled });
        }

        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is Guid handle ? handle : null;
    }

    public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(
        string schemaName,
        int maxCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<ScheduledMessageRecord>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var records = new List<ScheduledMessageRecord>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT TOP (@maxCount)
                         [TokenId], [ConversationHandle], [OperationKind], [TargetEndpoint], [PartitionKey],
                         [MessageTypesJson], [EnvelopeJsonUtf8], [ScheduledEnqueueTimeUtc], [Status],
                         [CreatedAtUtc], [DispatchedAtUtc]
                     FROM {tableName}
                     WHERE [Status] = @pendingStatus
                     ORDER BY [ScheduledEnqueueTimeUtc] ASC, [TokenId] ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@maxCount", SqlDbType.Int) { Value = maxCount });
                cmd.Parameters.Add(new SqlParameter("@pendingStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Pending });

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    records.Add(await ReadRecordAsync(reader, ct).ConfigureAwait(false));
                }

                return records;
            },
            cancellationToken);
    }

    public Task<long> CountPendingAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     SELECT COUNT_BIG(*)
                     FROM {tableName}
                     WHERE [Status] = @pendingStatus;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@pendingStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Pending });
                object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return scalar is null or DBNull ? 0L : Convert.ToInt64(scalar, System.Globalization.CultureInfo.InvariantCulture);
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<ScheduledMessageRecord>> ListFailedAsync(
        string schemaName,
        int maxCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<ScheduledMessageRecord>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var records = new List<ScheduledMessageRecord>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT TOP (@maxCount)
                         [TokenId], [ConversationHandle], [OperationKind], [TargetEndpoint], [PartitionKey],
                         [MessageTypesJson], [EnvelopeJsonUtf8], [ScheduledEnqueueTimeUtc], [Status],
                         [CreatedAtUtc], [DispatchedAtUtc]
                     FROM {tableName}
                     WHERE [Status] = @failedStatus
                     ORDER BY [ScheduledEnqueueTimeUtc] ASC, [TokenId] ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@maxCount", SqlDbType.Int) { Value = maxCount });
                cmd.Parameters.Add(new SqlParameter("@failedStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Failed });

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    records.Add(await ReadRecordAsync(reader, ct).ConfigureAwait(false));
                }

                return records;
            },
            cancellationToken);
    }

    public Task<long> CountFailedAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     SELECT COUNT_BIG(*)
                     FROM {tableName}
                     WHERE [Status] = @failedStatus;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@failedStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Failed });
                object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return scalar is null or DBNull ? 0L : Convert.ToInt64(scalar, System.Globalization.CultureInfo.InvariantCulture);
            },
            cancellationToken);
    }

    public Task<bool> DeleteFailedAsync(
        string schemaName,
        Guid tokenId,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     DELETE FROM {tableName}
                     WHERE [TokenId] = @tokenId AND [Status] = @failedStatus;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@tokenId", SqlDbType.UniqueIdentifier) { Value = tokenId });
                cmd.Parameters.Add(new SqlParameter("@failedStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Failed });
                return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) > 0;
            },
            cancellationToken);
    }

    public async Task MarkFailedAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        ScheduledMessageEntry entry,
        DateTime failedAtUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);
        DateTime normalizedFailedAtUtc = DateTime.SpecifyKind(failedAtUtc, DateTimeKind.Utc);
        DateTime createdAtUtc = entry.CreatedAtUtc == default
            ? normalizedFailedAtUtc
            : DateTime.SpecifyKind(entry.CreatedAtUtc.UtcDateTime, DateTimeKind.Utc);
        string? messageTypesJson = entry.MessageTypes is { Count: > 0 }
            ? JsonSerializer.Serialize(entry.MessageTypes)
            : null;

        await using var cmd = new SqlCommand(
            $"""
             UPDATE {tableName}
             SET [Status] = @failedStatus, [DispatchedAtUtc] = @failedAtUtc
             WHERE [TokenId] = @tokenId;

             IF @@ROWCOUNT = 0
             BEGIN
                 INSERT INTO {tableName}
                     ([TokenId], [ConversationHandle], [OperationKind], [TargetEndpoint], [PartitionKey],
                      [MessageTypesJson], [EnvelopeJsonUtf8], [ScheduledEnqueueTimeUtc], [Status], [CreatedAtUtc], [DispatchedAtUtc])
                 VALUES
                     (@tokenId, @conversationHandle, @operationKind, @targetEndpoint, @partitionKey,
                      @messageTypesJson, @envelopeJsonUtf8, @scheduledEnqueueTimeUtc, @failedStatus, @createdAtUtc, @failedAtUtc);
             END;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@failedStatus", SqlDbType.TinyInt) { Value = (byte)ScheduledMessageStatus.Failed });
        cmd.Parameters.Add(new SqlParameter("@failedAtUtc", SqlDbType.DateTime2, 3) { Value = normalizedFailedAtUtc });
        cmd.Parameters.Add(new SqlParameter("@tokenId", SqlDbType.UniqueIdentifier) { Value = entry.TokenId });
        cmd.Parameters.Add(new SqlParameter("@conversationHandle", SqlDbType.UniqueIdentifier) { Value = entry.ConversationHandle });
        cmd.Parameters.Add(new SqlParameter("@operationKind", SqlDbType.TinyInt) { Value = (byte)entry.OperationKind });
        cmd.Parameters.Add(new SqlParameter("@targetEndpoint", SqlDbType.NVarChar, EndpointColumnLength) { Value = (object?)entry.TargetEndpoint ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@partitionKey", SqlDbType.NVarChar, PartitionKeyColumnLength) { Value = (object?)entry.PartitionKey ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@messageTypesJson", SqlDbType.NVarChar, -1) { Value = (object?)messageTypesJson ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@envelopeJsonUtf8", SqlDbType.VarBinary, -1) { Value = entry.EnvelopeJsonUtf8.ToArray() });
        cmd.Parameters.Add(new SqlParameter("@scheduledEnqueueTimeUtc", SqlDbType.DateTime2, 3) { Value = DateTime.SpecifyKind(entry.ScheduledEnqueueTimeUtc.UtcDateTime, DateTimeKind.Utc) });
        cmd.Parameters.Add(new SqlParameter("@createdAtUtc", SqlDbType.DateTime2, 3) { Value = createdAtUtc });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<ScheduledMessageEntry> ReadEntryAsync(SqlDataReader reader, CancellationToken cancellationToken)
    {
        Guid tokenId = reader.GetGuid(0);
        var operationKind = (ScheduledMessageOperationKind)reader.GetByte(1);
        string? targetEndpoint = await reader.IsDBNullAsync(2, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(2);
        string? partitionKey = await reader.IsDBNullAsync(3, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(3);
        string? messageTypesJson = await reader.IsDBNullAsync(4, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(4);
        byte[] envelopeBytes = reader.GetFieldValue<byte[]>(5);
        DateTime scheduledUtc = reader.GetDateTime(6);
        Guid conversationHandle = reader.GetGuid(7);
        DateTime createdUtc = reader.GetDateTime(8);

        return new ScheduledMessageEntry(
            tokenId,
            operationKind,
            targetEndpoint,
            partitionKey,
            DeserializeMessageTypes(messageTypesJson),
            envelopeBytes,
            ToUtcOffset(scheduledUtc),
            conversationHandle,
            ToUtcOffset(createdUtc));
    }

    private static async Task<ScheduledMessageRecord> ReadRecordAsync(SqlDataReader reader, CancellationToken cancellationToken)
    {
        Guid tokenId = reader.GetGuid(0);
        Guid conversationHandle = reader.GetGuid(1);
        var operationKind = (ScheduledMessageOperationKind)reader.GetByte(2);
        string? targetEndpoint = await reader.IsDBNullAsync(3, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(3);
        string? partitionKey = await reader.IsDBNullAsync(4, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(4);
        string? messageTypesJson = await reader.IsDBNullAsync(5, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(5);
        byte[] envelopeBytes = reader.GetFieldValue<byte[]>(6);
        DateTime scheduledUtc = reader.GetDateTime(7);
        var status = (ScheduledMessageStatus)reader.GetByte(8);
        DateTime createdUtc = reader.GetDateTime(9);
        DateTime? dispatchedUtc = await reader.IsDBNullAsync(10, cancellationToken).ConfigureAwait(false) ? null : reader.GetDateTime(10);

        return new ScheduledMessageRecord(
            tokenId,
            conversationHandle,
            operationKind,
            targetEndpoint,
            partitionKey,
            DeserializeMessageTypes(messageTypesJson),
            envelopeBytes,
            ToUtcOffset(scheduledUtc),
            status,
            ToUtcOffset(createdUtc),
            dispatchedUtc.HasValue ? ToUtcOffset(dispatchedUtc.Value) : null);
    }

    private static string[] DeserializeMessageTypes(string? messageTypesJson)
    {
        if (string.IsNullOrWhiteSpace(messageTypesJson))
        {
            return [];
        }

        return JsonSerializer.Deserialize<string[]>(messageTypesJson) ?? [];
    }

    private static DateTimeOffset ToUtcOffset(DateTime value) =>
        new(DateTime.SpecifyKind(value, DateTimeKind.Utc), TimeSpan.Zero);
}
