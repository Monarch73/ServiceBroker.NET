using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="ITSqlDialogPoolStore"/> backed by <c>[sb].[TSqlDialogPool]</c>.
/// </summary>
internal sealed class SqlTSqlDialogPoolStore : ITSqlDialogPoolStore
{
    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlTSqlDialogPoolStore(IBrokerTransactionFactory transactionFactory)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
    }

    public async Task DeleteByConversationHandleAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName);

        await using var cmd = new SqlCommand(
            $"DELETE FROM {tableName} WHERE [ConversationHandle] = @handle;",
            sqlTx.Connection,
            sqlTx.Transaction);
        cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task<IReadOnlyList<TSqlExpiredDialogSlot>> ListExpiredSlotsAsync(
        string schemaName,
        DateTime utcNow,
        int maxBatchSize,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatchSize);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<TSqlExpiredDialogSlot>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var expired = new List<TSqlExpiredDialogSlot>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT TOP (@maxBatchSize) [TargetService], [SlotIndex], [ConversationHandle]
                     FROM {tableName}
                     WHERE [ExpiresAtUtc] <= @utcNow
                     ORDER BY [ExpiresAtUtc] ASC, [TargetService] ASC, [SlotIndex] ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@maxBatchSize", SqlDbType.Int) { Value = maxBatchSize });
                cmd.Parameters.Add(new SqlParameter("@utcNow", SqlDbType.DateTime2, 3) { Value = utcNow });

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    expired.Add(new TSqlExpiredDialogSlot(
                        TargetService: reader.GetString(0),
                        SlotIndex: reader.GetInt32(1),
                        ConversationHandle: reader.GetGuid(2)));
                }

                return expired;
            },
            cancellationToken);
    }

    public async Task<Guid?> ReplaceExpiredSlotAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string targetService,
        int slotIndex,
        Guid expectedOldHandle,
        Guid newHandle,
        DateTime createdAtUtc,
        DateTime expiresAtUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName);

        await using var cmd = new SqlCommand(
            $"""
             UPDATE {tableName}
             SET [ConversationHandle] = @newHandle,
                 [CreatedAtUtc]       = @createdAtUtc,
                 [ExpiresAtUtc]       = @expiresAtUtc
             OUTPUT DELETED.[ConversationHandle]
             WHERE [TargetService]      = @targetService
               AND [SlotIndex]          = @slotIndex
               AND [ConversationHandle] = @expectedOldHandle;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);
        cmd.Parameters.Add(new SqlParameter("@targetService", SqlDbType.NVarChar, 256) { Value = targetService });
        cmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = slotIndex });
        cmd.Parameters.Add(new SqlParameter("@expectedOldHandle", SqlDbType.UniqueIdentifier) { Value = expectedOldHandle });
        cmd.Parameters.Add(new SqlParameter("@newHandle", SqlDbType.UniqueIdentifier) { Value = newHandle });
        cmd.Parameters.Add(new SqlParameter("@createdAtUtc", SqlDbType.DateTime2, 3) { Value = createdAtUtc });
        cmd.Parameters.Add(new SqlParameter("@expiresAtUtc", SqlDbType.DateTime2, 3) { Value = expiresAtUtc });

        object? result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is Guid replacedHandle ? replacedHandle : null;
    }

    public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(
        string schemaName,
        string targetService,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<Guid>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var handles = new List<Guid>();

                await using var cmd = new SqlCommand(
                    $"""
                     DELETE FROM {tableName}
                     OUTPUT DELETED.[ConversationHandle]
                     WHERE [TargetService] = @target;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetService });

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    Guid handle = reader.GetGuid(0);
                    if (handle != Guid.Empty && !handles.Contains(handle))
                    {
                        handles.Add(handle);
                    }
                }

                return handles;
            },
            cancellationToken);
    }

    public Task DeleteAllAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"DELETE FROM {tableName};",
                    sqlTx.Connection,
                    sqlTx.Transaction);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            },
            cancellationToken);
    }

    public async Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        IReadOnlySet<string> excludedRemoteTargetServices,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(excludedRemoteTargetServices);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName);
        var toDelete = new List<(string Target, int SlotIndex, Guid Handle)>();

        await using (var selectCmd = new SqlCommand(
            $"""
             SELECT p.[TargetService], p.[SlotIndex], p.[ConversationHandle]
             FROM {tableName} AS p
             INNER JOIN sys.conversation_endpoints AS ce ON ce.[conversation_handle] = p.[ConversationHandle]
             CROSS JOIN (SELECT [service_broker_guid] FROM sys.databases WHERE [database_id] = DB_ID()) AS d
             WHERE (
                 (TRY_CONVERT(UNIQUEIDENTIFIER, ce.[far_broker_instance]) IS NOT NULL
                  AND TRY_CONVERT(UNIQUEIDENTIFIER, ce.[far_broker_instance]) <> d.[service_broker_guid])
                 OR ((ce.[far_broker_instance] IS NULL OR LEN(ce.[far_broker_instance]) = 0)
                     AND NOT EXISTS (
                         SELECT 1
                         FROM sys.services AS svc
                         WHERE svc.[name] = p.[TargetService] COLLATE Latin1_General_BIN
                     ))
                 OR ((ce.[far_broker_instance] IS NULL OR LEN(ce.[far_broker_instance]) = 0)
                     AND EXISTS (
                         SELECT 1
                         FROM sys.transmission_queue AS tq
                         WHERE tq.[conversation_handle] = p.[ConversationHandle]
                           AND (
                               (TRY_CONVERT(UNIQUEIDENTIFIER, tq.[to_broker_instance]) IS NOT NULL
                                AND TRY_CONVERT(UNIQUEIDENTIFIER, tq.[to_broker_instance]) <> d.[service_broker_guid])
                               OR LEN(ISNULL(tq.[transmission_status], N'')) > 0
                           )
                     ))
             );
             """,
            sqlTx.Connection,
            sqlTx.Transaction))
        {
            await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                string target = reader.GetString(0);
                if (SqlDialogPoolStore.IsExcludedRemoteTarget(target, excludedRemoteTargetServices))
                {
                    continue;
                }

                toDelete.Add((target, reader.GetInt32(1), reader.GetGuid(2)));
            }
        }

        var handles = new List<Guid>(toDelete.Count);
        foreach ((string target, int slotIndex, Guid handle) in toDelete)
        {
            await using var delCmd = new SqlCommand(
                $"""
                 DELETE FROM {tableName}
                 WHERE [TargetService]      = @target
                   AND [SlotIndex]          = @slotIndex
                   AND [ConversationHandle] = @handle;
                 """,
                sqlTx.Connection,
                sqlTx.Transaction);
            delCmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = target });
            delCmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = slotIndex });
            delCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = handle });
            if (await delCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) > 0
                && handle != Guid.Empty
                && !handles.Contains(handle))
            {
                handles.Add(handle);
            }
        }

        return handles;
    }
}
