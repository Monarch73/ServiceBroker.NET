using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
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
}
