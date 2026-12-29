using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IDialogPoolStore"/> backed by <c>[sb].[DialogPool]</c>.
/// </summary>
internal sealed class SqlDialogPoolStore : IDialogPoolStore
{
    private const byte ActiveDialogState = 1;

    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlDialogPoolStore(IBrokerTransactionFactory transactionFactory)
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
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);

        await using var cmd = new SqlCommand(
            $"DELETE FROM {tableName} WHERE [ConversationHandle] = @handle;",
            sqlTx.Connection,
            sqlTx.Transaction);
        cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(initiatorService);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);

        await using var selectCmd = new SqlCommand(
            $"""
             SELECT [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc], [MessageCount]
             FROM {tableName} WITH (UPDLOCK, ROWLOCK)
             WHERE [InitiatorService] = @initiator
               AND [TargetService] = @target
               AND [SlotIndex] = @slotIndex
               AND [State] = @activeState;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        selectCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = initiatorService });
        selectCmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetService });
        selectCmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = slotIndex });
        selectCmd.Parameters.Add(new SqlParameter("@activeState", SqlDbType.TinyInt) { Value = ActiveDialogState });

        await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return new PersistedDialogSlot(
            ConversationHandle: reader.GetGuid(0),
            CreatedAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc)),
            ExpiresAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc)),
            MessageCount: reader.GetInt64(3));
    }

    public async Task<bool> TryInsertSlotAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        Guid conversationHandle,
        DateTime createdAtUtc,
        DateTime expiresAtUtc,
        int messageCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(initiatorService);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);
        ArgumentOutOfRangeException.ThrowIfNegative(messageCount);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);

        await using var insertCmd = new SqlCommand(
            $"""
             BEGIN TRY
                 INSERT INTO {tableName}
                     ([InitiatorService], [TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc], [MessageCount], [State])
                 VALUES
                     (@initiator, @target, @slotIndex, @handle, @createdAt, @expiresAt, @messageCount, @activeState);
                 SELECT CAST(1 AS BIT);
             END TRY
             BEGIN CATCH
                 IF ERROR_NUMBER() IN ({SqlErrorNumbers.PrimaryKeyViolation}, {SqlErrorNumbers.UniqueIndexViolation}) AND XACT_STATE() = 1
                 BEGIN
                     SELECT CAST(0 AS BIT);
                 END
                 ELSE
                 BEGIN
                     THROW;
                 END
             END CATCH
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        insertCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = initiatorService });
        insertCmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetService });
        insertCmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = slotIndex });
        insertCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
        insertCmd.Parameters.Add(new SqlParameter("@createdAt", SqlDbType.DateTime2, 3) { Value = createdAtUtc });
        insertCmd.Parameters.Add(new SqlParameter("@expiresAt", SqlDbType.DateTime2, 3) { Value = expiresAtUtc });
        insertCmd.Parameters.Add(new SqlParameter("@messageCount", SqlDbType.BigInt) { Value = (long)messageCount });
        insertCmd.Parameters.Add(new SqlParameter("@activeState", SqlDbType.TinyInt) { Value = ActiveDialogState });

        object? scalar = await insertCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is true;
    }

    public async Task UpsertSlotAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        Guid conversationHandle,
        DateTime createdAtUtc,
        DateTime expiresAtUtc,
        int messageCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(initiatorService);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);
        ArgumentOutOfRangeException.ThrowIfNegative(messageCount);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);

        await using var upsertCmd = new SqlCommand(
            $"""
             UPDATE {tableName}
             SET [ConversationHandle] = @handle,
                 [CreatedAtUtc]       = @createdAt,
                 [ExpiresAtUtc]       = @expiresAt,
                 [MessageCount]       = @messageCount,
                 [State]              = @activeState
             WHERE [InitiatorService] = @initiator
               AND [TargetService]    = @target
               AND [SlotIndex]        = @slotIndex;

             IF @@ROWCOUNT = 0
             BEGIN
                 INSERT INTO {tableName}
                     ([InitiatorService], [TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc], [MessageCount], [State])
                 VALUES
                     (@initiator, @target, @slotIndex, @handle, @createdAt, @expiresAt, @messageCount, @activeState);
             END
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        upsertCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = initiatorService });
        upsertCmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetService });
        upsertCmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = slotIndex });
        upsertCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
        upsertCmd.Parameters.Add(new SqlParameter("@createdAt", SqlDbType.DateTime2, 3) { Value = createdAtUtc });
        upsertCmd.Parameters.Add(new SqlParameter("@expiresAt", SqlDbType.DateTime2, 3) { Value = expiresAtUtc });
        upsertCmd.Parameters.Add(new SqlParameter("@messageCount", SqlDbType.BigInt) { Value = (long)messageCount });
        upsertCmd.Parameters.Add(new SqlParameter("@activeState", SqlDbType.TinyInt) { Value = ActiveDialogState });

        await upsertCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task DeleteByInitiatorAsync(
        string schemaName,
        string initiatorService,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(initiatorService);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var deleteCmd = new SqlCommand(
                    $"DELETE FROM {tableName} WHERE [InitiatorService] = @initiator;",
                    sqlTx.Connection,
                    sqlTx.Transaction);
                deleteCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = initiatorService });
                await deleteCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            },
            cancellationToken);
    }

    public Task DeleteSlotIfHandleMatchesAsync(
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        Guid conversationHandle,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(initiatorService);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     DELETE FROM {tableName}
                     WHERE [InitiatorService]   = @initiator
                       AND [TargetService]      = @target
                       AND [SlotIndex]          = @slotIndex
                       AND [ConversationHandle] = @handle;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = initiatorService });
                cmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetService });
                cmd.Parameters.Add(new SqlParameter("@slotIndex", SqlDbType.Int) { Value = slotIndex });
                cmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(
        string schemaName,
        string targetService,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);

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

    public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) =>
        _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    "SELECT [service_broker_guid] FROM sys.databases WHERE [database_id] = DB_ID();",
                    sqlTx.Connection,
                    sqlTx.Transaction);
                object? result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                return result is Guid guid ? guid : Guid.Empty;
            },
            cancellationToken);

    public async Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(
        IReadOnlyList<Guid> conversationHandles,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(conversationHandles);
        if (conversationHandles.Count == 0)
        {
            return new HashSet<Guid>();
        }

        try
        {
            return await _transactionFactory.ExecuteAutonomousAsync<IReadOnlySet<Guid>>(
                async (tx, ct) =>
                {
                    SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                    var healthy = new HashSet<Guid>();

                    string[] paramNames = new string[conversationHandles.Count];
                    for (int i = 0; i < conversationHandles.Count; i++)
                    {
                        paramNames[i] = string.Create(CultureInfo.InvariantCulture, $"@h{i}");
                    }

                    await using var cmd = new SqlCommand(
                        $"""
                         SELECT [conversation_handle]
                         FROM sys.conversation_endpoints
                         WHERE [conversation_handle] IN ({string.Join(", ", paramNames)})
                           AND [state] IN ('SO', 'CO');
                         """,
                        sqlTx.Connection,
                        sqlTx.Transaction);

                    for (int i = 0; i < conversationHandles.Count; i++)
                    {
                        cmd.Parameters.Add(new SqlParameter(paramNames[i], SqlDbType.UniqueIdentifier) { Value = conversationHandles[i] });
                    }

                    await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        healthy.Add(reader.GetGuid(0));
                    }

                    return healthy;
                },
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is SqlException || (ex is InvalidOperationException && !cancellationToken.IsCancellationRequested))
        {
            // Graceful least-privilege degradation if VIEW DATABASE STATE is not granted,
            // or pool exhaustion prevents acquiring an autonomous probe connection.
            return new HashSet<Guid>();
        }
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

        // Serialize concurrent multi-instance startup cleanups for the same schema.
        await using (var lockCmd = new SqlCommand("sys.sp_getapplock", sqlTx.Connection, sqlTx.Transaction)
        {
            CommandType = CommandType.StoredProcedure,
            CommandTimeout = 35,
        })
        {
            lockCmd.Parameters.Add(new SqlParameter("@Resource", SqlDbType.NVarChar, 255)
            {
                Value = $"ServiceBroker.Net:DialogPoolCrossDbCleanup:{schemaName}",
            });
            lockCmd.Parameters.Add(new SqlParameter("@LockMode", SqlDbType.VarChar, 32) { Value = "Exclusive" });
            lockCmd.Parameters.Add(new SqlParameter("@LockOwner", SqlDbType.VarChar, 32) { Value = "Transaction" });
            lockCmd.Parameters.Add(new SqlParameter("@LockTimeout", SqlDbType.Int) { Value = 30_000 });
            SqlParameter returnParam = lockCmd.Parameters.Add(new SqlParameter("@Result", SqlDbType.Int)
            {
                Direction = ParameterDirection.ReturnValue,
            });
            await lockCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            int lockResult = returnParam.Value is int rc ? rc : -999;
            if (lockResult < 0)
            {
                throw new BrokerUnavailableException(
                    $"Timed out acquiring cross-database dialog cleanup lock (sp_getapplock returned {lockResult}).");
            }
        }

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);
        var toDelete = new List<(string Initiator, string Target, int SlotIndex, Guid Handle)>();

        await using (var selectCmd = new SqlCommand(
            $"""
             SELECT p.[InitiatorService], p.[TargetService], p.[SlotIndex], p.[ConversationHandle]
             FROM {tableName} AS p
             INNER JOIN sys.conversation_endpoints AS ce ON ce.[conversation_handle] = p.[ConversationHandle]
             CROSS JOIN (SELECT [service_broker_guid] FROM sys.databases WHERE [database_id] = DB_ID()) AS d
             WHERE (
                 ce.[far_broker_instance] IS NULL
                 OR LEN(ce.[far_broker_instance]) = 0
                 OR TRY_CONVERT(UNIQUEIDENTIFIER, ce.[far_broker_instance]) IS NULL
                 OR TRY_CONVERT(UNIQUEIDENTIFIER, ce.[far_broker_instance]) <> d.[service_broker_guid]
             );
             """,
            sqlTx.Connection,
            sqlTx.Transaction))
        {
            await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                string target = reader.GetString(1);
                if (IsExcludedRemoteTarget(target, excludedRemoteTargetServices))
                {
                    continue;
                }

                toDelete.Add((reader.GetString(0), target, reader.GetInt32(2), reader.GetGuid(3)));
            }
        }

        var handles = new List<Guid>(toDelete.Count);
        foreach ((string initiator, string target, int slotIndex, Guid handle) in toDelete)
        {
            await using var delCmd = new SqlCommand(
                $"""
                 DELETE FROM {tableName}
                 WHERE [InitiatorService]   = @initiator
                   AND [TargetService]      = @target
                   AND [SlotIndex]          = @slotIndex
                   AND [ConversationHandle] = @handle;
                 """,
                sqlTx.Connection,
                sqlTx.Transaction);
            delCmd.Parameters.Add(new SqlParameter("@initiator", SqlDbType.NVarChar, 256) { Value = initiator });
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

    public async Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> serviceUris,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(serviceUris);

        if (serviceUris.Count == 0)
        {
            return new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        }

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string serviceUrisJson = JsonSerializer.Serialize(serviceUris);
        var existing = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        await using var cmd = new SqlCommand(
            """
            SELECT j.[ServiceUri]
            FROM OPENJSON(@ServiceUrisJson) WITH ([ServiceUri] NVARCHAR(256) '$') AS j
            WHERE EXISTS (
                SELECT 1
                FROM sys.services AS svc
                WHERE svc.[name] = j.[ServiceUri] COLLATE Latin1_General_BIN
            )
            OR ISNULL(HAS_PERMS_BY_NAME(N'[' + REPLACE(j.[ServiceUri], N']', N']]') + N']', N'SERVICE', N'SEND'), 0) = 1;
            """,
            sqlTx.Connection,
            sqlTx.Transaction);
        cmd.Parameters.Add(new SqlParameter("@ServiceUrisJson", SqlDbType.NVarChar, -1) { Value = serviceUrisJson });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!reader.IsDBNull(0))
            {
                existing.Add(reader.GetString(0));
            }
        }

        return existing;
    }

    internal static bool IsExcludedRemoteTarget(string targetService, IReadOnlySet<string> excludedRemoteTargetServices)
    {
        if (excludedRemoteTargetServices.Count == 0)
        {
            return false;
        }

        if (excludedRemoteTargetServices.Contains(targetService))
        {
            return true;
        }

        return TopologyModel.TryExtractEndpointSlugFromServiceUri(targetService, out string? slug)
            && excludedRemoteTargetServices.Contains(slug);
    }
}
