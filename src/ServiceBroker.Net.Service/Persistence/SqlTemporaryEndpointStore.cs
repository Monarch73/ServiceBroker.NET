using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="ITemporaryEndpointStore"/> backed by <c>[sb].[TemporaryEndpoints]</c>.
/// All conversation teardown uses standard <c>END CONVERSATION @handle;</c>.
/// </summary>
internal sealed class SqlTemporaryEndpointStore : ITemporaryEndpointStore
{
    private const int MaxLockResourceLength = 255;
    private const int RegistrationLockTimeoutMs = 10_000;
    private const int DrainBatchSize = 100;
    private const int MaxDrainBatches = 20;
    private const string TempEndpointLockResourcePrefix = "ServiceBroker.Net:TempEndpoints:";

    private const string AcquireLockSql = """
        DECLARE @rc INT;
        EXEC @rc = sp_getapplock
            @Resource = @Resource,
            @LockMode = 'Exclusive',
            @LockOwner = 'Transaction',
            @LockTimeout = @LockTimeoutMs;
        SELECT @rc;
        """;

    private const string SelectColumnsSql = """
        [EndpointName],
        [QueueName],
        [ServiceName],
        [DeadLetterQueueName],
        [DeadLetterServiceName],
        [OwnerInstanceId],
        [OwnerPrincipalId],
        [ApplicationName],
        [OrphanTtlSeconds],
        [State],
        [CreatedAtUtc],
        [LastHeartbeatUtc],
        [ExpiresAtUtc]
        """;

    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly QueuePoisonHandlingReconciler _poisonReconciler;

    public SqlTemporaryEndpointStore(
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        QueuePoisonHandlingReconciler poisonReconciler)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(poisonReconciler);

        _transactionFactory = transactionFactory;
        _transport = transport;
        _poisonReconciler = poisonReconciler;
    }

    public Task<TemporaryEndpointRegistrationResult> RegisterOrRenewAsync(
        string schemaName,
        TemporaryEndpointRecord record,
        int maxTemporaryEndpoints,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxTemporaryEndpoints);

        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.TemporaryEndpointsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await AcquireRegistrationLockAsync(sqlTx, validSchema, ct).ConfigureAwait(false);

                TemporaryEndpointRecord? existing = await ReadSingleAsync(
                    sqlTx,
                    $"SELECT {SelectColumnsSql} FROM {tableName} WITH (UPDLOCK, HOLDLOCK) WHERE [EndpointName] = @endpointName;",
                    cmd => cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = record.EndpointName }),
                    ct).ConfigureAwait(false);

                if (existing is not null)
                {
                    if (existing.IsDraining)
                    {
                        return new TemporaryEndpointRegistrationResult(
                            TemporaryEndpointRegistrationOutcome.DrainingConflict,
                            existing,
                            $"Temporary endpoint '{record.EndpointName}' is currently draining.");
                    }

                    if (!HasMatchingPrincipal(existing.OwnerPrincipalId, record.OwnerPrincipalId))
                    {
                        return new TemporaryEndpointRegistrationResult(
                            TemporaryEndpointRegistrationOutcome.OwnershipConflict,
                            existing,
                            "Principal does not own the existing temporary endpoint.");
                    }

                    if (!string.Equals(existing.OwnerInstanceId, record.OwnerInstanceId, StringComparison.Ordinal))
                    {
                        return new TemporaryEndpointRegistrationResult(
                            TemporaryEndpointRegistrationOutcome.OwnershipConflict,
                            existing,
                            "Client instance does not own the existing temporary endpoint.");
                    }

                    await using var updateCmd = new SqlCommand(
                        $"""
                         UPDATE {tableName}
                         SET [ApplicationName]  = @applicationName,
                             [OrphanTtlSeconds] = @orphanTtlSeconds,
                             [LastHeartbeatUtc] = @lastHeartbeatUtc,
                             [ExpiresAtUtc]     = @expiresAtUtc
                         WHERE [EndpointName] = @endpointName;
                         """,
                        sqlTx.Connection,
                        sqlTx.Transaction);

                    updateCmd.Parameters.Add(new SqlParameter("@applicationName", SqlDbType.NVarChar, 128) { Value = record.ApplicationName });
                    updateCmd.Parameters.Add(new SqlParameter("@orphanTtlSeconds", SqlDbType.Int) { Value = record.OrphanTtlSeconds });
                    updateCmd.Parameters.Add(new SqlParameter("@lastHeartbeatUtc", SqlDbType.DateTime2, 3) { Value = record.LastHeartbeatUtc.UtcDateTime });
                    updateCmd.Parameters.Add(new SqlParameter("@expiresAtUtc", SqlDbType.DateTime2, 3) { Value = record.ExpiresAtUtc.UtcDateTime });
                    updateCmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = record.EndpointName });
                    await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    TemporaryEndpointRecord renewed = existing with
                    {
                        ApplicationName = record.ApplicationName,
                        OrphanTtlSeconds = record.OrphanTtlSeconds,
                        LastHeartbeatUtc = record.LastHeartbeatUtc,
                        ExpiresAtUtc = record.ExpiresAtUtc,
                    };

                    return new TemporaryEndpointRegistrationResult(
                        TemporaryEndpointRegistrationOutcome.Renewed,
                        renewed);
                }

                await using (var countCmd = new SqlCommand($"SELECT COUNT(1) FROM {tableName};", sqlTx.Connection, sqlTx.Transaction))
                {
                    int currentCount = Convert.ToInt32(await countCmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
                    if (currentCount >= maxTemporaryEndpoints)
                    {
                        return new TemporaryEndpointRegistrationResult(
                            TemporaryEndpointRegistrationOutcome.LimitExceeded,
                            ConflictDetail: $"Current temporary endpoint count ({currentCount}) reached MaxTemporaryEndpoints ({maxTemporaryEndpoints}).");
                    }
                }

                await using var insertCmd = new SqlCommand(
                    $"""
                     INSERT INTO {tableName} (
                         [EndpointName],
                         [QueueName],
                         [ServiceName],
                         [DeadLetterQueueName],
                         [DeadLetterServiceName],
                         [OwnerInstanceId],
                         [OwnerPrincipalId],
                         [ApplicationName],
                         [OrphanTtlSeconds],
                         [State],
                         [CreatedAtUtc],
                         [LastHeartbeatUtc],
                         [ExpiresAtUtc]
                     )
                     VALUES (
                         @endpointName,
                         @queueName,
                         @serviceName,
                         @deadLetterQueueName,
                         @deadLetterServiceName,
                         @ownerInstanceId,
                         @ownerPrincipalId,
                         @applicationName,
                         @orphanTtlSeconds,
                         @state,
                         @createdAtUtc,
                         @lastHeartbeatUtc,
                         @expiresAtUtc
                     );
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                insertCmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = record.EndpointName });
                insertCmd.Parameters.Add(new SqlParameter("@queueName", SqlDbType.NVarChar, 128) { Value = record.QueueName });
                insertCmd.Parameters.Add(new SqlParameter("@serviceName", SqlDbType.NVarChar, 256) { Value = record.ServiceName });
                insertCmd.Parameters.Add(new SqlParameter("@deadLetterQueueName", SqlDbType.NVarChar, 128) { Value = (object?)record.DeadLetterQueueName ?? DBNull.Value });
                insertCmd.Parameters.Add(new SqlParameter("@deadLetterServiceName", SqlDbType.NVarChar, 256) { Value = (object?)record.DeadLetterServiceName ?? DBNull.Value });
                insertCmd.Parameters.Add(new SqlParameter("@ownerInstanceId", SqlDbType.NVarChar, 128) { Value = record.OwnerInstanceId });
                insertCmd.Parameters.Add(new SqlParameter("@ownerPrincipalId", SqlDbType.NVarChar, 256) { Value = (object?)record.OwnerPrincipalId ?? DBNull.Value });
                insertCmd.Parameters.Add(new SqlParameter("@applicationName", SqlDbType.NVarChar, 128) { Value = record.ApplicationName });
                insertCmd.Parameters.Add(new SqlParameter("@orphanTtlSeconds", SqlDbType.Int) { Value = record.OrphanTtlSeconds });
                insertCmd.Parameters.Add(new SqlParameter("@state", SqlDbType.TinyInt) { Value = (byte)TemporaryEndpointState.Active });
                insertCmd.Parameters.Add(new SqlParameter("@createdAtUtc", SqlDbType.DateTime2, 3) { Value = record.CreatedAtUtc.UtcDateTime });
                insertCmd.Parameters.Add(new SqlParameter("@lastHeartbeatUtc", SqlDbType.DateTime2, 3) { Value = record.LastHeartbeatUtc.UtcDateTime });
                insertCmd.Parameters.Add(new SqlParameter("@expiresAtUtc", SqlDbType.DateTime2, 3) { Value = record.ExpiresAtUtc.UtcDateTime });
                await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                return new TemporaryEndpointRegistrationResult(
                    TemporaryEndpointRegistrationOutcome.Created,
                    record with { State = (byte)TemporaryEndpointState.Active });
            },
            cancellationToken);
    }

    public Task<bool> TryRenewLeaseAsync(
        string schemaName,
        string endpointName,
        string ownerInstanceId,
        string? ownerPrincipalId,
        DateTimeOffset lastHeartbeatUtc,
        DateTimeOffset expiresAtUtc,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.TemporaryEndpointsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     UPDATE {tableName}
                     SET [LastHeartbeatUtc] = @lastHeartbeatUtc,
                         [ExpiresAtUtc]     = @expiresAtUtc
                     WHERE [EndpointName] = @endpointName
                       AND [State] = @activeState
                       AND [OwnerInstanceId] = @ownerInstanceId
                       AND (([OwnerPrincipalId] IS NULL AND @ownerPrincipalId IS NULL) OR [OwnerPrincipalId] = @ownerPrincipalId);
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@lastHeartbeatUtc", SqlDbType.DateTime2, 3) { Value = lastHeartbeatUtc.UtcDateTime });
                cmd.Parameters.Add(new SqlParameter("@expiresAtUtc", SqlDbType.DateTime2, 3) { Value = expiresAtUtc.UtcDateTime });
                cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = validEndpoint });
                cmd.Parameters.Add(new SqlParameter("@activeState", SqlDbType.TinyInt) { Value = (byte)TemporaryEndpointState.Active });
                cmd.Parameters.Add(new SqlParameter("@ownerInstanceId", SqlDbType.NVarChar, 128) { Value = ownerInstanceId });
                cmd.Parameters.Add(new SqlParameter("@ownerPrincipalId", SqlDbType.NVarChar, 256) { Value = (object?)ownerPrincipalId ?? DBNull.Value });

                int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                return affected > 0;
            },
            cancellationToken);
    }

    public Task<bool> MarkDrainingAsync(
        string schemaName,
        string endpointName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.TemporaryEndpointsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     UPDATE {tableName}
                     SET [State] = @drainingState
                     WHERE [EndpointName] = @endpointName;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@drainingState", SqlDbType.TinyInt) { Value = (byte)TemporaryEndpointState.Draining });
                cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = validEndpoint });

                int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                return affected > 0;
            },
            cancellationToken);
    }

    public Task<bool> DeleteAsync(
        string schemaName,
        string endpointName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.TemporaryEndpointsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"DELETE FROM {tableName} WHERE [EndpointName] = @endpointName;",
                    sqlTx.Connection,
                    sqlTx.Transaction);

                cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = validEndpoint });
                int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                return affected > 0;
            },
            cancellationToken);
    }

    public Task<TemporaryEndpointRecord?> GetByNameAsync(
        string schemaName,
        string endpointName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.TemporaryEndpointsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                return ReadSingleAsync(
                    sqlTx,
                    $"SELECT {SelectColumnsSql} FROM {tableName} WHERE [EndpointName] = @endpointName;",
                    cmd => cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = validEndpoint }),
                    ct);
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<TemporaryEndpointRecord>> ListAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.TemporaryEndpointsTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<TemporaryEndpointRecord>>(
            (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                return ReadManyAsync(
                    sqlTx,
                    $"SELECT {SelectColumnsSql} FROM {tableName} ORDER BY [EndpointName] ASC;",
                    configureParameters: null,
                    ct);
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<TemporaryEndpointRecord>> ListExpiredOrDrainingAsync(
        string schemaName,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.TemporaryEndpointsTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<TemporaryEndpointRecord>>(
            (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                return ReadManyAsync(
                    sqlTx,
                    $"""
                     SELECT {SelectColumnsSql}
                     FROM {tableName}
                     WHERE [State] = @drainingState
                        OR [ExpiresAtUtc] <= @nowUtc
                     ORDER BY [State] DESC, [ExpiresAtUtc] ASC;
                     """,
                    cmd =>
                    {
                        cmd.Parameters.Add(new SqlParameter("@drainingState", SqlDbType.TinyInt) { Value = (byte)TemporaryEndpointState.Draining });
                        cmd.Parameters.Add(new SqlParameter("@nowUtc", SqlDbType.DateTime2, 3) { Value = nowUtc.UtcDateTime });
                    },
                    ct);
            },
            cancellationToken);
    }

    public Task ExecuteProvisioningStatementsAsync(
        ITopologyModel model,
        EndpointTopologyModel endpoint,
        CancellationToken cancellationToken = default)
    {
        IReadOnlyList<string> statements = TopologyScriptGenerator.GenerateTemporaryEndpointCreateStatements(model, endpoint);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                foreach (string statement in statements)
                {
                    await using var cmd = new SqlCommand(statement, sqlTx.Connection, sqlTx.Transaction);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            },
            cancellationToken);
    }

    public async Task DrainAndEndConversationsAsync(
        string schemaName,
        TemporaryEndpointRecord record,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);

        await DrainQueueAndEndConversationsAsync(validSchema, record.QueueName, record.ServiceName, cancellationToken)
            .ConfigureAwait(false);

        if (record.HasDeadLetterQueue)
        {
            await DrainQueueAndEndConversationsAsync(
                validSchema,
                record.DeadLetterQueueName!,
                record.DeadLetterServiceName!,
                cancellationToken).ConfigureAwait(false);
        }
    }

    public Task<bool?> TryGetQueuePoisonHandlingAsync(
        string schemaName,
        string queueName,
        CancellationToken cancellationToken = default) =>
        _poisonReconciler.TryGetQueuePoisonHandlingAsync(schemaName, queueName, cancellationToken);

    public Task<bool> TryReconcileQueuePoisonHandlingAsync(
        string schemaName,
        string queueName,
        bool expectedEnabled,
        Action<bool>? onDeferredAltered = null,
        CancellationToken cancellationToken = default) =>
        _poisonReconciler.ReconcileSingleQueueAsync(
            schemaName,
            queueName,
            expectedEnabled,
            onDeferredAltered,
            cancellationToken);

    public async Task<bool> TryDropObjectsAsync(
        string schemaName,
        TemporaryEndpointRecord record,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        string dropScript = TopologyScriptGenerator.GenerateTemporaryEndpointDropStatement(
            schemaName,
            record.QueueName,
            record.ServiceName,
            record.DeadLetterQueueName,
            record.DeadLetterServiceName);

        try
        {
            await _transactionFactory.ExecuteAutonomousAsync(
                async (tx, ct) =>
                {
                    SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                    try
                    {
                        await using var cmd = new SqlCommand(dropScript, sqlTx.Connection, sqlTx.Transaction);
                        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                    finally
                    {
                        try
                        {
                            await using var resetCmd = new SqlCommand("SET LOCK_TIMEOUT -1;", sqlTx.Connection, sqlTx.Transaction);
                            await resetCmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
                        }
                        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
                        {
                            // Best-effort reset before returning connection to pool.
                        }
                    }
                },
                cancellationToken).ConfigureAwait(false);

            return true;
        }
        catch (SqlException ex) when (IsDeferredDropSqlError(ex))
        {
            return false;
        }
    }

    private static bool IsDeferredDropSqlError(SqlException exception) =>
        exception.Number is SqlErrorNumbers.LockRequestTimeout or SqlErrorNumbers.DeadlockVictim;

    private static bool HasMatchingPrincipal(string? existingPrincipalId, string? candidatePrincipalId) =>
        string.Equals(existingPrincipalId, candidatePrincipalId, StringComparison.Ordinal);

    private static async Task AcquireRegistrationLockAsync(
        SqlBrokerTransactionContext sqlTx,
        string schemaName,
        CancellationToken cancellationToken)
    {
        await using var lockCommand = new SqlCommand(AcquireLockSql, sqlTx.Connection, sqlTx.Transaction);
        lockCommand.Parameters.Add("@Resource", SqlDbType.NVarChar, MaxLockResourceLength).Value = $"{TempEndpointLockResourcePrefix}{schemaName}";
        lockCommand.Parameters.Add("@LockTimeoutMs", SqlDbType.Int).Value = RegistrationLockTimeoutMs;

        object? scalar = await lockCommand.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        int resultCode = Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
        if (resultCode < 0)
        {
            throw new ServiceBrokerConfigurationException(
                $"Failed to acquire temporary endpoint registration lock (sp_getapplock returned {resultCode}).");
        }
    }

    private async Task DrainQueueAndEndConversationsAsync(
        string schemaName,
        string queueName,
        string serviceUri,
        CancellationToken cancellationToken)
    {
        var handles = new HashSet<Guid>();

        try
        {
            for (int batchIndex = 0; batchIndex < MaxDrainBatches; batchIndex++)
            {
                int receivedCount = await _transactionFactory.ExecuteAutonomousAsync(
                    async (tx, ct) =>
                    {
                        IReadOnlyList<ReceivedBrokerMessage> batch = await _transport.ReceiveBatchAsync(
                            tx,
                            schemaName,
                            queueName,
                            DrainBatchSize,
                            waitTimeoutMs: 0,
                            ct).ConfigureAwait(false);

                        foreach (ReceivedBrokerMessage message in batch)
                        {
                            if (message.ConversationHandle != Guid.Empty && handles.Add(message.ConversationHandle))
                            {
                                await _transport
                                    .TryEndConversationIgnoringDialogErrorsAsync(tx, message.ConversationHandle, ct)
                                    .ConfigureAwait(false);
                            }
                        }

                        return batch.Count;
                    },
                    cancellationToken).ConfigureAwait(false);

                if (receivedCount < DrainBatchSize)
                {
                    break;
                }
            }
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsInvalidObjectName(ex) || SqlTransientErrorDetector.IsQueueDisabled(ex))
        {
            // Queue was already dropped or disabled before draining.
        }

        IReadOnlyList<Guid> openHandles = await TryQueryOpenConversationHandlesAsync(serviceUri, cancellationToken)
            .ConfigureAwait(false);
        if (openHandles.Count == 0)
        {
            return;
        }

        await _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                foreach (Guid handle in openHandles)
                {
                    if (handles.Add(handle))
                    {
                        await _transport
                            .TryEndConversationIgnoringDialogErrorsAsync(tx, handle, ct)
                            .ConfigureAwait(false);
                    }
                }
            },
            cancellationToken).ConfigureAwait(false);
    }

    private async Task<IReadOnlyList<Guid>> TryQueryOpenConversationHandlesAsync(
        string serviceUri,
        CancellationToken cancellationToken)
    {
        try
        {
            return await _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<Guid>>(
                async (tx, ct) =>
                {
                    SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                    var found = new List<Guid>();

                    await using var cmd = new SqlCommand(
                        """
                         SELECT ce.[conversation_handle]
                         FROM sys.conversation_endpoints AS ce
                         LEFT JOIN sys.services AS s ON ce.[service_id] = s.[service_id]
                         WHERE (ce.[far_service] = @serviceUri OR s.[name] = @serviceUri)
                           AND ce.[state] IN ('SO', 'CO', 'DI', 'DO', 'ER');
                         """,
                        sqlTx.Connection,
                        sqlTx.Transaction);

                    cmd.Parameters.Add(new SqlParameter("@serviceUri", SqlDbType.NVarChar, 256) { Value = serviceUri });

                    await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        found.Add(reader.GetGuid(0));
                    }

                    return found;
                },
                cancellationToken).ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            // Graceful least-privilege degradation if VIEW DATABASE STATE is not granted.
            return [];
        }
    }

    private static async Task<TemporaryEndpointRecord?> ReadSingleAsync(
        SqlBrokerTransactionContext sqlTx,
        string sql,
        Action<SqlCommand> configureParameters,
        CancellationToken cancellationToken)
    {
        await using var cmd = new SqlCommand(sql, sqlTx.Connection, sqlTx.Transaction);
        configureParameters(cmd);
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            ? ReadRecord(reader)
            : null;
    }

    private static async Task<IReadOnlyList<TemporaryEndpointRecord>> ReadManyAsync(
        SqlBrokerTransactionContext sqlTx,
        string sql,
        Action<SqlCommand>? configureParameters,
        CancellationToken cancellationToken)
    {
        var results = new List<TemporaryEndpointRecord>();
        await using var cmd = new SqlCommand(sql, sqlTx.Connection, sqlTx.Transaction);
        configureParameters?.Invoke(cmd);
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            results.Add(ReadRecord(reader));
        }

        return results;
    }

    private static TemporaryEndpointRecord ReadRecord(SqlDataReader reader) =>
        new(
            EndpointName: reader.GetString(0),
            QueueName: reader.GetString(1),
            ServiceName: reader.GetString(2),
            DeadLetterQueueName: reader.IsDBNull(3) ? null : reader.GetString(3),
            DeadLetterServiceName: reader.IsDBNull(4) ? null : reader.GetString(4),
            OwnerInstanceId: reader.GetString(5),
            OwnerPrincipalId: reader.IsDBNull(6) ? null : reader.GetString(6),
            ApplicationName: reader.GetString(7),
            OrphanTtlSeconds: reader.GetInt32(8),
            State: reader.GetByte(9),
            CreatedAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(10), DateTimeKind.Utc)),
            LastHeartbeatUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(11), DateTimeKind.Utc)),
            ExpiresAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(12), DateTimeKind.Utc)));
}
