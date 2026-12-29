using System.Collections.Concurrent;
using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Reconciles <c>POISON_MESSAGE_HANDLING</c> on existing Service Broker queues using individual autocommit
/// <c>SET LOCK_TIMEOUT</c> + <c>ALTER QUEUE</c> statements so rolling updates never block healthy queues or stall startup.
/// </summary>
internal sealed partial class QueuePoisonHandlingReconciler
{
    /// <summary>Default per-queue SQL <c>LOCK_TIMEOUT</c> in milliseconds.</summary>
    public const int DefaultLockTimeoutMs = 500;

    /// <summary>Default maximum cumulative time spent altering existing queues during startup or endpoint registration.</summary>
    public static readonly TimeSpan DefaultStartupTimeBudget = TimeSpan.FromSeconds(2);

    /// <summary>Default background retry interval for deferred queue alterations.</summary>
    public static readonly TimeSpan DefaultBackgroundRetryInterval = TimeSpan.FromSeconds(10);

    private const int MaxIdentifierLength = 128;

    private const string ReadSchemaQueuesSql = """
        SELECT q.name, q.is_poison_message_handling_enabled
        FROM sys.service_queues AS q
        INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
        WHERE s.name = @Schema;
        """;

    private const string ReadSingleQueueSql = """
        SELECT q.is_poison_message_handling_enabled
        FROM sys.service_queues AS q
        INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
        WHERE s.name = @Schema AND q.name = @Name;
        """;

    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly ILogger? _logger;
    private readonly TimeProvider _timeProvider;
    private readonly int _lockTimeoutMs;
    private readonly ConcurrentDictionary<QueueKey, bool> _deferredQueues = new();
    private readonly ConcurrentDictionary<QueueKey, DeferredTempQueueRecord> _deferredTemporaryQueues = new();
    private readonly ConcurrentDictionary<QueueKey, bool> _loggedNonLockFailures = new();
    private int _needsFullRescan;

    public QueuePoisonHandlingReconciler(
        ISqlConnectionFactory connectionFactory,
        ILogger<QueuePoisonHandlingReconciler>? logger = null,
        TimeProvider? timeProvider = null,
        int lockTimeoutMs = DefaultLockTimeoutMs)
        : this(connectionFactory, (ILogger?)logger, timeProvider, lockTimeoutMs)
    {
    }

    internal QueuePoisonHandlingReconciler(
        ISqlConnectionFactory connectionFactory,
        ILogger? logger,
        TimeProvider? timeProvider = null,
        int lockTimeoutMs = DefaultLockTimeoutMs)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(lockTimeoutMs);

        _connectionFactory = connectionFactory;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _lockTimeoutMs = lockTimeoutMs;
    }

    /// <summary>Gets whether there are deferred queues or a pending full rescan awaiting background reconciliation.</summary>
    public bool HasPendingWork =>
        !_deferredQueues.IsEmpty
        || !_deferredTemporaryQueues.IsEmpty
        || Volatile.Read(ref _needsFullRescan) != 0;

    /// <summary>Gets whether there are deferred temporary-endpoint queue updates awaiting background reconciliation.</summary>
    public bool HasPendingTemporaryWork => !_deferredTemporaryQueues.IsEmpty;

    /// <summary>
    /// Compares all queues in <paramref name="model"/> against SQL Server catalog state and applies any needed
    /// <c>POISON_MESSAGE_HANDLING</c> updates outside any transaction with a short per-queue lock timeout.
    /// </summary>
    public async Task ReconcileModelAsync(
        SqlConnection? existingConnection,
        ITopologyModel model,
        TimeSpan? timeBudget,
        bool isBackgroundPass,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(model);

        SqlConnection? ownedConnection = null;
        SqlConnection connection;
        try
        {
            if (existingConnection is not null)
            {
                connection = existingConnection;
            }
            else
            {
                ownedConnection = await _connectionFactory.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
                connection = ownedConnection;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (!isBackgroundPass && ex is not OutOfMemoryException)
        {
            Interlocked.Exchange(ref _needsFullRescan, 1);
            if (_logger is not null)
            {
                LogAlterFailed(_logger, $"[{model.SchemaName}].*", "OPEN CONNECTION", ex);
            }

            return;
        }

        try
        {
            Dictionary<string, bool> actualByName;
            try
            {
                actualByName = await ReadSchemaQueuesAsync(connection, model.SchemaName, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!isBackgroundPass && ex is not OutOfMemoryException)
            {
                Interlocked.Exchange(ref _needsFullRescan, 1);
                if (_logger is not null)
                {
                    LogAlterFailed(_logger, $"[{model.SchemaName}].*", "SELECT sys.service_queues", ex);
                }

                return;
            }

            long startedTs = _timeProvider.GetTimestamp();
            var modelQueueNames = new HashSet<string>(model.Queues.Count, StringComparer.OrdinalIgnoreCase);
            for (int i = 0; i < model.Queues.Count; i++)
            {
                modelQueueNames.Add(model.Queues[i].QueueName);
            }

            foreach (QueueKey existingKey in _deferredQueues.Keys)
            {
                if (string.Equals(existingKey.SchemaName, model.SchemaName, StringComparison.OrdinalIgnoreCase)
                    && !modelQueueNames.Contains(existingKey.QueueName))
                {
                    _deferredQueues.TryRemove(existingKey, out _);
                }
            }

            try
            {
                for (int i = 0; i < model.Queues.Count; i++)
                {
                    ServiceBrokerQueueDefinition queue = model.Queues[i];
                    if (!actualByName.TryGetValue(queue.QueueName, out bool actualEnabled))
                    {
                        continue;
                    }

                    var key = new QueueKey(queue.SchemaName, queue.QueueName);
                    if (actualEnabled == queue.EnableNativePoisonMessageHandling)
                    {
                        _deferredQueues.TryRemove(key, out _);
                        _loggedNonLockFailures.TryRemove(key, out _);
                        continue;
                    }

                    if (timeBudget.HasValue && _timeProvider.GetElapsedTime(startedTs) >= timeBudget.Value)
                    {
                        MarkDeferredAndLogWarningOnce(key, queue.EnableNativePoisonMessageHandling);
                        continue;
                    }

                    QueueAlterOutcome outcome = await TryAlterQueueAutocommitAsync(
                        connection,
                        queue.SchemaName,
                        queue.QueueName,
                        queue.EnableNativePoisonMessageHandling,
                        cancellationToken).ConfigureAwait(false);

                    switch (outcome)
                    {
                        case QueueAlterOutcome.Altered:
                            bool wasDeferred = _deferredQueues.TryRemove(key, out _);
                            _loggedNonLockFailures.TryRemove(key, out _);
                            if ((wasDeferred || isBackgroundPass) && _logger is not null)
                            {
                                string qualified = SqlIdentifierValidator.FormatSchemaQualifiedObject(queue.SchemaName, queue.QueueName);
                                LogQueueAltered(_logger, qualified, queue.EnableNativePoisonMessageHandling ? "ON" : "OFF");
                            }

                            break;

                        case QueueAlterOutcome.LockContention:
                            MarkDeferredAndLogWarningOnce(key, queue.EnableNativePoisonMessageHandling);
                            break;

                        case QueueAlterOutcome.FailedOther:
                            _deferredQueues.TryRemove(key, out _);
                            break;
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!isBackgroundPass && ex is not OutOfMemoryException)
            {
                Interlocked.Exchange(ref _needsFullRescan, 1);
                if (_logger is not null)
                {
                    LogAlterFailed(_logger, $"[{model.SchemaName}].*", "ALTER QUEUE", ex);
                }

                return;
            }

            if (isBackgroundPass)
            {
                Interlocked.Exchange(ref _needsFullRescan, 0);
                await ReconcileDeferredTemporaryQueuesAsync(connection, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (ownedConnection is not null)
            {
                await ownedConnection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Reads the live <c>sys.service_queues.is_poison_message_handling_enabled</c> bit for a single queue,
    /// returning <see langword="null"/> if the queue does not exist.
    /// </summary>
    public async Task<bool?> TryGetQueuePoisonHandlingAsync(
        string schemaName,
        string queueName,
        CancellationToken cancellationToken)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validQueue = SqlIdentifierValidator.ValidateSqlObjectName(queueName);

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        return await ReadSingleQueueAsync(connection, validSchema, validQueue, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Retries only deferred temporary-endpoint <c>POISON_MESSAGE_HANDLING</c> updates outside any transaction.
    /// Never inspects or alters durable endpoint queues.
    /// </summary>
    public async Task ReconcileDeferredTemporaryQueuesOnlyAsync(CancellationToken cancellationToken)
    {
        if (_deferredTemporaryQueues.IsEmpty)
        {
            return;
        }

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        await ReconcileDeferredTemporaryQueuesAsync(connection, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reconciles a single queue (used for temporary endpoint renewals) outside any transaction with a short lock timeout.
    /// Returns the actual live <c>is_poison_message_handling_enabled</c> value after the attempt.
    /// </summary>
    public async Task<bool> ReconcileSingleQueueAsync(
        string schemaName,
        string queueName,
        bool expectedEnabled,
        Action<bool>? onDeferredAltered,
        CancellationToken cancellationToken)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validQueue = SqlIdentifierValidator.ValidateSqlObjectName(queueName);
        var key = new QueueKey(validSchema, validQueue);

        bool? actual = null;
        try
        {
            await using SqlConnection connection = await _connectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);

            actual = await ReadSingleQueueAsync(connection, validSchema, validQueue, cancellationToken).ConfigureAwait(false);
            if (actual is null)
            {
                _deferredTemporaryQueues.TryRemove(key, out _);
                return expectedEnabled;
            }

            if (actual.Value == expectedEnabled)
            {
                _deferredTemporaryQueues.TryRemove(key, out _);
                _loggedNonLockFailures.TryRemove(key, out _);
                return actual.Value;
            }

            QueueAlterOutcome outcome = await TryAlterQueueAutocommitAsync(
                connection,
                validSchema,
                validQueue,
                expectedEnabled,
                cancellationToken).ConfigureAwait(false);

            switch (outcome)
            {
                case QueueAlterOutcome.Altered:
                    bool wasDeferred = _deferredTemporaryQueues.TryRemove(key, out _);
                    _loggedNonLockFailures.TryRemove(key, out _);
                    if (wasDeferred && _logger is not null)
                    {
                        string qualified = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, validQueue);
                        LogQueueAltered(_logger, qualified, expectedEnabled ? "ON" : "OFF");
                    }

                    return expectedEnabled;

                case QueueAlterOutcome.LockContention:
                    MarkTemporaryDeferredAndLogWarningOnce(key, expectedEnabled, onDeferredAltered);
                    return actual.Value;

                default:
                    _deferredTemporaryQueues.TryRemove(key, out _);
                    return actual.Value;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            MarkTemporaryDeferredAndLogWarningOnce(key, expectedEnabled, onDeferredAltered);
            return actual ?? expectedEnabled;
        }
    }

    private static async Task<Dictionary<string, bool>> ReadSchemaQueuesAsync(
        SqlConnection connection,
        string schemaName,
        CancellationToken cancellationToken)
    {
        var result = new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase);
        await using var cmd = new SqlCommand(ReadSchemaQueuesSql, connection);
        cmd.Parameters.Add("@Schema", SqlDbType.NVarChar, MaxIdentifierLength).Value = schemaName;
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            result[reader.GetString(0)] = reader.GetBoolean(1);
        }

        return result;
    }

    private static async Task<bool?> ReadSingleQueueAsync(
        SqlConnection connection,
        string schemaName,
        string queueName,
        CancellationToken cancellationToken)
    {
        await using var cmd = new SqlCommand(ReadSingleQueueSql, connection);
        cmd.Parameters.Add("@Schema", SqlDbType.NVarChar, MaxIdentifierLength).Value = schemaName;
        cmd.Parameters.Add("@Name", SqlDbType.NVarChar, MaxIdentifierLength).Value = queueName;
        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is null or DBNull ? null : Convert.ToBoolean(scalar, CultureInfo.InvariantCulture);
    }

    private async Task ReconcileDeferredTemporaryQueuesAsync(SqlConnection connection, CancellationToken cancellationToken)
    {
        KeyValuePair<QueueKey, DeferredTempQueueRecord>[] snapshot = [.. _deferredTemporaryQueues];
        for (int i = 0; i < snapshot.Length; i++)
        {
            QueueKey key = snapshot[i].Key;
            DeferredTempQueueRecord entry = snapshot[i].Value;

            bool? actual = await ReadSingleQueueAsync(connection, key.SchemaName, key.QueueName, cancellationToken)
                .ConfigureAwait(false);
            if (actual is null)
            {
                _deferredTemporaryQueues.TryRemove(key, out _);
                _loggedNonLockFailures.TryRemove(key, out _);
                continue;
            }

            if (actual.Value == entry.ExpectedEnabled)
            {
                _deferredTemporaryQueues.TryRemove(key, out _);
                _loggedNonLockFailures.TryRemove(key, out _);
                entry.OnAltered?.Invoke(entry.ExpectedEnabled);
                continue;
            }

            QueueAlterOutcome outcome = await TryAlterQueueAutocommitAsync(
                connection,
                key.SchemaName,
                key.QueueName,
                entry.ExpectedEnabled,
                cancellationToken).ConfigureAwait(false);

            switch (outcome)
            {
                case QueueAlterOutcome.Altered:
                    _deferredTemporaryQueues.TryRemove(key, out _);
                    _loggedNonLockFailures.TryRemove(key, out _);
                    if (_logger is not null)
                    {
                        string qualified = SqlIdentifierValidator.FormatSchemaQualifiedObject(key.SchemaName, key.QueueName);
                        LogQueueAltered(_logger, qualified, entry.ExpectedEnabled ? "ON" : "OFF");
                    }

                    entry.OnAltered?.Invoke(entry.ExpectedEnabled);
                    break;

                case QueueAlterOutcome.FailedOther:
                    _deferredTemporaryQueues.TryRemove(key, out _);
                    break;
            }
        }
    }

    private async Task<QueueAlterOutcome> TryAlterQueueAutocommitAsync(
        SqlConnection connection,
        string schemaName,
        string queueName,
        bool expectedEnabled,
        CancellationToken cancellationToken)
    {
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
        string alterSql = TopologyScriptGenerator.BuildAlterQueuePoisonMessageHandlingStatement(
            schemaName,
            queueName,
            expectedEnabled);
        string commandSql = string.Create(
            CultureInfo.InvariantCulture,
            $"SET LOCK_TIMEOUT {_lockTimeoutMs};\n{alterSql}");

        try
        {
            await using var cmd = new SqlCommand(commandSql, connection);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return QueueAlterOutcome.Altered;
        }
        catch (SqlException ex) when (ex.Number is SqlErrorNumbers.LockRequestTimeout or SqlErrorNumbers.DeadlockVictim)
        {
            return QueueAlterOutcome.LockContention;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (
            ex is not OutOfMemoryException
            && (connection.State != ConnectionState.Open || SqlTransientErrorDetector.IsTransient(ex)))
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            var key = new QueueKey(schemaName, queueName);
            bool shouldLog = !_loggedNonLockFailures.TryGetValue(key, out bool loggedExpected) || loggedExpected != expectedEnabled;
            _loggedNonLockFailures[key] = expectedEnabled;
            if (shouldLog && _logger is not null)
            {
                LogAlterFailed(_logger, qualifiedQueue, alterSql, ex);
            }

            return QueueAlterOutcome.FailedOther;
        }
        finally
        {
            if (connection.State == ConnectionState.Open)
            {
                try
                {
                    await using var resetCmd = new SqlCommand("SET LOCK_TIMEOUT -1;", connection);
                    await resetCmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is SqlException or InvalidOperationException)
                {
                    // Best-effort reset before returning connection to pool.
                }
            }
        }
    }

    private void MarkTemporaryDeferredAndLogWarningOnce(QueueKey key, bool expectedEnabled, Action<bool>? onDeferredAltered)
    {
        bool shouldLog = !_deferredTemporaryQueues.TryGetValue(key, out DeferredTempQueueRecord? previous)
            || previous.ExpectedEnabled != expectedEnabled;
        _deferredTemporaryQueues[key] = new DeferredTempQueueRecord(expectedEnabled, onDeferredAltered);
        if (shouldLog && _logger is not null)
        {
            string qualified = SqlIdentifierValidator.FormatSchemaQualifiedObject(key.SchemaName, key.QueueName);
            string alterSql = TopologyScriptGenerator.BuildAlterQueuePoisonMessageHandlingStatement(
                key.SchemaName,
                key.QueueName,
                expectedEnabled);
            LogAlterDeferred(_logger, qualified, alterSql);
        }
    }

    private void MarkDeferredAndLogWarningOnce(QueueKey key, bool expectedEnabled)
    {
        bool shouldLog = !_deferredQueues.TryGetValue(key, out bool previousExpected) || previousExpected != expectedEnabled;
        _deferredQueues[key] = expectedEnabled;
        if (shouldLog && _logger is not null)
        {
            string qualified = SqlIdentifierValidator.FormatSchemaQualifiedObject(key.SchemaName, key.QueueName);
            string alterSql = TopologyScriptGenerator.BuildAlterQueuePoisonMessageHandlingStatement(
                key.SchemaName,
                key.QueueName,
                expectedEnabled);
            LogAlterDeferred(_logger, qualified, alterSql);
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterDeferred,
        EventName = "QueuePoisonMessageHandlingAlterDeferred",
        Level = LogLevel.Warning,
        Message = "Deferred POISON_MESSAGE_HANDLING update for queue '{QueueName}' due to active lock contention or startup budget; will retry in the background. Manual SQL: {AlterSql}")]
    private static partial void LogAlterDeferred(ILogger logger, string queueName, string alterSql);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAltered,
        EventName = "QueuePoisonMessageHandlingAltered",
        Level = LogLevel.Information,
        Message = "Updated POISON_MESSAGE_HANDLING to {TargetStatus} for queue '{QueueName}'.")]
    private static partial void LogQueueAltered(ILogger logger, string queueName, string targetStatus);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterFailed,
        EventName = "QueuePoisonMessageHandlingAlterFailed",
        Level = LogLevel.Warning,
        Message = "Failed to update POISON_MESSAGE_HANDLING for queue '{QueueName}' (startup continues). SQL: {AlterSql}")]
    private static partial void LogAlterFailed(ILogger logger, string queueName, string alterSql, Exception exception);

    private enum QueueAlterOutcome
    {
        Altered,
        LockContention,
        FailedOther,
    }

    private readonly record struct QueueKey(string SchemaName, string QueueName) : IEquatable<QueueKey>
    {
        public bool Equals(QueueKey other) =>
            string.Equals(SchemaName, other.SchemaName, StringComparison.OrdinalIgnoreCase)
            && string.Equals(QueueName, other.QueueName, StringComparison.OrdinalIgnoreCase);

        public override int GetHashCode()
        {
            var hash = new HashCode();
            hash.Add(SchemaName, StringComparer.OrdinalIgnoreCase);
            hash.Add(QueueName, StringComparer.OrdinalIgnoreCase);
            return hash.ToHashCode();
        }
    }

    private sealed record DeferredTempQueueRecord(bool ExpectedEnabled, Action<bool>? OnAltered);
}
