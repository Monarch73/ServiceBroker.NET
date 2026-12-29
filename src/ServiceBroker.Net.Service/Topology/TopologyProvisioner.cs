using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Verifies SQL Server Service Broker readiness and executes <see cref="ProvisioningMode.AutoCreate"/>,
/// <see cref="ProvisioningMode.ValidateOnly"/>, or <see cref="ProvisioningMode.None"/> against SQL Server
/// (<c>FR-006</c>–<c>FR-009</c>, <c>NFR-009</c>, <c>ADR-006</c>).
/// </summary>
public sealed partial class TopologyProvisioner
{
    private const int MaxIdentifierLength = 128;
    private const int MaxLockResourceLength = 255;
    private const int MaxUriParameterLength = 256;
    private const int MaxDescriptionLength = 256;
    private const int MaxLibraryVersionLength = 64;
    private const string ProvisioningLockResourcePrefix = "ServiceBroker.Net:Provisioning:";

    private const string ProbeReadinessSql = """
        SELECT
            CAST(SERVERPROPERTY('EngineEdition') AS INT) AS EngineEdition,
            d.is_broker_enabled,
            d.service_broker_guid,
            d.name AS DatabaseName,
            CAST(SERVERPROPERTY('ProductMajorVersion') AS INT) AS ProductMajorVersion,
            CAST(d.compatibility_level AS INT) AS CompatibilityLevel
        FROM sys.databases AS d
        WHERE d.database_id = DB_ID();
        """;

    private const string AcquireProvisioningLockSql = """
        DECLARE @rc INT;
        EXEC @rc = sp_getapplock
            @Resource = @Resource,
            @LockMode = 'Exclusive',
            @LockOwner = 'Transaction',
            @LockTimeout = @LockTimeoutMs;
        SELECT @rc;
        """;

    private const string SchemaExistsSql = "SELECT 1 FROM sys.schemas WHERE name = @Name;";
    private const string MessageTypeExistsSql = "SELECT 1 FROM sys.service_message_types WHERE name = @Name;";
    private const string ContractExistsSql = "SELECT 1 FROM sys.service_contracts WHERE name = @Name;";
    private const string TableExistsSql = "SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = @Name;";
    private const string IndexExistsSql = "SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = @Table AND i.name = @Name;";
    private const string QueuePoisonStateSql =
        "SELECT q.is_poison_message_handling_enabled FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = @Schema AND q.name = @Name;";
    private const string ServiceExistsSql = "SELECT 1 FROM sys.services WHERE name = @Name;";
    private const string ProcedureExistsSql = "SELECT 1 FROM sys.procedures AS p INNER JOIN sys.schemas AS s ON p.schema_id = s.schema_id WHERE s.name = @Schema AND p.name = @Name;";

    private const string FunctionExistsSql = "SELECT 1 FROM sys.objects AS o INNER JOIN sys.schemas AS s ON o.schema_id = s.schema_id WHERE s.name = @Schema AND o.name = @Name AND o.type = 'FN';";
    private const string SubscriptionColumnExistsSql = $"SELECT 1 FROM sys.columns AS c INNER JOIN sys.tables AS t ON c.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = N'{TopologyModel.SubscriptionsTableName}' AND c.name = @Name;";
    private const string SubscriptionPrimaryKeyColumnExistsSql = $"SELECT 1 FROM sys.indexes AS i INNER JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id INNER JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = N'{TopologyModel.SubscriptionsTableName}' AND i.is_primary_key = 1 AND c.name = @Name;";
    private const string BindingKeyColumnName = "BindingKey";

    private static readonly string[] RoutingColumnNames = [BindingKeyColumnName, "RoutingKeyPattern", "HeaderFiltersJson", "MatchAllHeaders"];

    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly QueuePoisonHandlingReconciler _reconciler;
    private readonly ILogger<TopologyProvisioner>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="TopologyProvisioner"/> class.
    /// </summary>
    /// <param name="connectionFactory">Factory creating SQL Server connections.</param>
    /// <param name="logger">Optional logger for provisioning diagnostics.</param>
    public TopologyProvisioner(
        ISqlConnectionFactory connectionFactory,
        ILogger<TopologyProvisioner>? logger = null)
        : this(
            connectionFactory,
            new QueuePoisonHandlingReconciler(connectionFactory, (ILogger?)logger),
            logger)
    {
    }

    internal TopologyProvisioner(
        ISqlConnectionFactory connectionFactory,
        QueuePoisonHandlingReconciler reconciler,
        ILogger<TopologyProvisioner>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(reconciler);
        _connectionFactory = connectionFactory;
        _reconciler = reconciler;
        _logger = logger;
    }

    /// <summary>
    /// Executes startup readiness verification and topology provisioning or validation according to <paramref name="options"/>.
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <param name="options">Provisioning mode and lock options.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The completed <see cref="TopologyProvisioningResult"/>.</returns>
    public async Task<TopologyProvisioningResult> ProvisionAsync(
        ITopologyModel model,
        TopologyOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(options);

        if (options.ProvisioningMode == ProvisioningMode.None && options.SkipBrokerReadinessCheck)
        {
            return new TopologyProvisioningResult(
                ProvisioningMode.None,
                DatabaseName: null,
                EngineEdition: null,
                ServiceBrokerGuid: null,
                SchemaVersion: null,
                BrokerGuidChanged: false);
        }

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        BrokerReadinessInfo readiness = await ProbeReadinessAsync(connection, cancellationToken).ConfigureAwait(false);
        EngineEditionValidator.Validate(
            readiness.EngineEdition,
            readiness.DatabaseName,
            readiness.ProductMajorVersion,
            readiness.CompatibilityLevel,
            _logger);

        if (!readiness.IsBrokerEnabled)
        {
            throw new ServiceBrokerNotEnabledException(readiness.DatabaseName);
        }

        return options.ProvisioningMode switch
        {
            ProvisioningMode.None => new TopologyProvisioningResult(
                ProvisioningMode.None,
                readiness.DatabaseName,
                readiness.EngineEdition,
                readiness.ServiceBrokerGuid,
                SchemaVersion: null,
                BrokerGuidChanged: false),

            ProvisioningMode.ValidateOnly => await ValidateOnlyAsync(connection, model, readiness, cancellationToken)
                .ConfigureAwait(false),

            ProvisioningMode.AutoCreate => await AutoCreateAsync(
                    connection,
                    model,
                    readiness,
                    options.ProvisioningLockTimeoutMs,
                    cancellationToken)
                .ConfigureAwait(false),

            _ => throw new ServiceBrokerConfigurationException($"Unsupported ProvisioningMode '{options.ProvisioningMode}'."),
        };
    }

    private static async Task<BrokerReadinessInfo> ProbeReadinessAsync(
        SqlConnection connection,
        CancellationToken cancellationToken)
    {
        await using var command = new SqlCommand(ProbeReadinessSql, connection);
        await using SqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            throw new ServiceBrokerConfigurationException("Unable to read current database metadata from sys.databases.");
        }

        return new BrokerReadinessInfo(
            EngineEdition: reader.GetInt32(0),
            IsBrokerEnabled: reader.GetBoolean(1),
            ServiceBrokerGuid: reader.GetGuid(2),
            DatabaseName: reader.GetString(3),
            ProductMajorVersion: reader.IsDBNull(4) ? null : reader.GetInt32(4),
            CompatibilityLevel: reader.IsDBNull(5) ? null : reader.GetInt32(5));
    }

    private async Task<TopologyProvisioningResult> ValidateOnlyAsync(
        SqlConnection connection,
        ITopologyModel model,
        BrokerReadinessInfo readiness,
        CancellationToken cancellationToken)
    {
        var missing = new List<string>();
        bool schemaVersionsTableExists = await ValidateRequiredObjectsAsync(connection, model, missing, cancellationToken)
            .ConfigureAwait(false);

        int? appliedVersion = schemaVersionsTableExists
            ? await ValidateAppliedSchemaVersionAsync(connection, model, missing, cancellationToken).ConfigureAwait(false)
            : null;

        if (missing.Count > 0)
        {
            throw new TopologyValidationException(
                $"Service Broker topology validation failed for database '{readiness.DatabaseName}'. Missing {missing.Count} required object(s): {string.Join(", ", missing)}.",
                missing);
        }

        return new TopologyProvisioningResult(
            ProvisioningMode.ValidateOnly,
            readiness.DatabaseName,
            readiness.EngineEdition,
            readiness.ServiceBrokerGuid,
            appliedVersion,
            BrokerGuidChanged: false);
    }

    private async Task<bool> ValidateRequiredObjectsAsync(
        SqlConnection connection,
        ITopologyModel model,
        List<string> missing,
        CancellationToken cancellationToken)
    {
        if (!await ExistsAsync(connection, null, SchemaExistsSql, "@Name", model.SchemaName, cancellationToken)
                .ConfigureAwait(false))
        {
            missing.Add($"SCHEMA:[{model.SchemaName}]");
        }

        await CollectMissingNamedObjectsAsync(
            connection,
            model.MessageTypes.Select(static mt => mt.Uri),
            MessageTypeExistsSql,
            "MESSAGE TYPE",
            missing,
            cancellationToken).ConfigureAwait(false);

        await CollectMissingNamedObjectsAsync(
            connection,
            model.Contracts.Select(static c => c.Uri),
            ContractExistsSql,
            "CONTRACT",
            missing,
            cancellationToken).ConfigureAwait(false);

        bool schemaVersionsTableExists = await ValidateMetadataTablesAsync(connection, model, missing, cancellationToken)
            .ConfigureAwait(false);

        await ValidateQueuesAsync(connection, model, missing, cancellationToken).ConfigureAwait(false);

        await CollectMissingNamedObjectsAsync(
            connection,
            model.Services.Select(static s => s.ServiceUri),
            ServiceExistsSql,
            "SERVICE",
            missing,
            cancellationToken).ConfigureAwait(false);

        foreach (string procName in model.StoredProcedures)
        {
            if (!await SchemaObjectExistsAsync(
                    connection,
                    null,
                    ProcedureExistsSql,
                    model.SchemaName,
                    procName,
                    cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"PROCEDURE:[{model.SchemaName}].[{procName}]");
            }
        }

        foreach (string functionName in model.ScalarFunctions)
        {
            if (!await SchemaObjectExistsAsync(
                    connection,
                    null,
                    FunctionExistsSql,
                    model.SchemaName,
                    functionName,
                    cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"FUNCTION:[{model.SchemaName}].[{functionName}]");
            }
        }

        return schemaVersionsTableExists;
    }

    private static async Task CollectMissingNamedObjectsAsync(
        SqlConnection connection,
        IEnumerable<string> names,
        string sql,
        string objectLabel,
        List<string> missing,
        CancellationToken cancellationToken)
    {
        foreach (string name in names)
        {
            if (!await ExistsAsync(connection, null, sql, "@Name", name, cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"{objectLabel}:[{name}]");
            }
        }
    }

    private static async Task<bool> ValidateMetadataTablesAsync(
        SqlConnection connection,
        ITopologyModel model,
        List<string> missing,
        CancellationToken cancellationToken)
    {
        bool schemaVersionsTableExists = false;
        foreach (string tableName in model.MetadataTables)
        {
            bool exists = await SchemaObjectExistsAsync(
                connection,
                null,
                TableExistsSql,
                model.SchemaName,
                tableName,
                cancellationToken).ConfigureAwait(false);

            if (!exists)
            {
                missing.Add($"TABLE:[{model.SchemaName}].[{tableName}]");
            }
            else if (string.Equals(tableName, TopologyModel.SchemaVersionsTableName, StringComparison.Ordinal))
            {
                schemaVersionsTableExists = true;
            }
            else if (string.Equals(tableName, TopologyModel.RecurringSchedulesTableName, StringComparison.Ordinal))
            {
                await ValidateRecurringScheduleIndexesAsync(connection, model.SchemaName, missing, cancellationToken)
                    .ConfigureAwait(false);
            }
            else if (string.Equals(tableName, TopologyModel.SubscriptionsTableName, StringComparison.Ordinal))
            {
                await ValidateSubscriptionRoutingColumnsAsync(connection, model.SchemaName, missing, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        return schemaVersionsTableExists;
    }

    private static async Task ValidateSubscriptionRoutingColumnsAsync(
        SqlConnection connection,
        string schemaName,
        List<string> missing,
        CancellationToken cancellationToken)
    {
        foreach (string columnName in RoutingColumnNames)
        {
            if (!await SchemaObjectExistsAsync(
                    connection,
                    null,
                    SubscriptionColumnExistsSql,
                    schemaName,
                    columnName,
                    cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"COLUMN:[{schemaName}].[{TopologyModel.SubscriptionsTableName}].[{columnName}]");
            }
        }

        if (!await SchemaObjectExistsAsync(
                connection,
                null,
                SubscriptionPrimaryKeyColumnExistsSql,
                schemaName,
                BindingKeyColumnName,
                cancellationToken).ConfigureAwait(false))
        {
            missing.Add($"PRIMARY KEY:[{schemaName}].[{TopologyModel.SubscriptionsTableName}].({BindingKeyColumnName})");
        }
    }

    private static async Task ValidateRecurringScheduleIndexesAsync(
        SqlConnection connection,
        string schemaName,
        List<string> missing,
        CancellationToken cancellationToken)
    {
        string[] requiredIndexes =
        [
            TopologyModel.FormatRecurringConversationHandleIndexName(schemaName),
            TopologyModel.FormatRecurringListingIndexName(schemaName),
        ];

        foreach (string indexName in requiredIndexes)
        {
            bool exists = await TableIndexExistsAsync(
                connection,
                null,
                schemaName,
                TopologyModel.RecurringSchedulesTableName,
                indexName,
                cancellationToken).ConfigureAwait(false);

            if (!exists)
            {
                missing.Add($"INDEX:[{schemaName}].[{TopologyModel.RecurringSchedulesTableName}].[{indexName}]");
            }
        }
    }

    private async Task ValidateQueuesAsync(
        SqlConnection connection,
        ITopologyModel model,
        List<string> missing,
        CancellationToken cancellationToken)
    {
        foreach (ServiceBrokerQueueDefinition queue in model.Queues)
        {
            await using var cmd = new SqlCommand(QueuePoisonStateSql, connection);
            cmd.Parameters.Add("@Schema", SqlDbType.NVarChar, MaxIdentifierLength).Value = queue.SchemaName;
            cmd.Parameters.Add("@Name", SqlDbType.NVarChar, MaxIdentifierLength).Value = queue.QueueName;
            object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);

            if (scalar is null or DBNull)
            {
                missing.Add($"QUEUE:[{queue.SchemaName}].[{queue.QueueName}]");
                continue;
            }

            bool actualEnabled = Convert.ToBoolean(scalar, CultureInfo.InvariantCulture);
            if (actualEnabled != queue.EnableNativePoisonMessageHandling && _logger is not null)
            {
                string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(queue.SchemaName, queue.QueueName);
                string actualStatus = actualEnabled ? "ON" : "OFF";
                string expectedStatus = queue.EnableNativePoisonMessageHandling ? "ON" : "OFF";
                string remediationSql = $"ALTER QUEUE {qualifiedQueue} WITH POISON_MESSAGE_HANDLING (STATUS = {expectedStatus});";
                LogQueuePoisonMessageHandlingMismatch(_logger, qualifiedQueue, actualStatus, expectedStatus, remediationSql);
            }
        }
    }

    private static async Task<int?> ValidateAppliedSchemaVersionAsync(
        SqlConnection connection,
        ITopologyModel model,
        List<string> missing,
        CancellationToken cancellationToken)
    {
        int? appliedVersion = await ReadMaxSchemaVersionAsync(connection, null, model.SchemaName, cancellationToken)
            .ConfigureAwait(false);

        if (appliedVersion is > TopologyModel.CurrentSchemaVersion)
        {
            throw new IncompatibleSchemaVersionException(appliedVersion.Value, TopologyModel.CurrentSchemaVersion);
        }

        if (appliedVersion is null or < TopologyModel.CurrentSchemaVersion)
        {
            missing.Add($"SCHEMA VERSION:{TopologyModel.CurrentSchemaVersion}");
        }

        return appliedVersion;
    }

    private async Task<TopologyProvisioningResult> AutoCreateAsync(
        SqlConnection connection,
        ITopologyModel model,
        BrokerReadinessInfo readiness,
        int lockTimeoutMs,
        CancellationToken cancellationToken)
    {
        if (lockTimeoutMs <= 0)
        {
            throw new ServiceBrokerConfigurationException("ProvisioningLockTimeoutMs must be greater than zero.");
        }

        bool brokerGuidChanged;
        await using (var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false))
        {
            try
            {
                await AcquireProvisioningLockAsync(connection, transaction, model.SchemaName, lockTimeoutMs, cancellationToken)
                    .ConfigureAwait(false);

                await VerifyExistingSchemaCompatibilityAsync(connection, transaction, model.SchemaName, cancellationToken)
                    .ConfigureAwait(false);

                await ExecuteProvisioningDdlAsync(connection, transaction, model, cancellationToken)
                    .ConfigureAwait(false);

                brokerGuidChanged = await UpsertSchemaVersionAsync(
                    connection,
                    transaction,
                    model.SchemaName,
                    readiness.ServiceBrokerGuid,
                    cancellationToken).ConfigureAwait(false);

                if (brokerGuidChanged)
                {
                    await PurgeBrokerStateTablesAsync(connection, transaction, model.SchemaName, cancellationToken)
                        .ConfigureAwait(false);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                await SafeRollbackAsync(transaction).ConfigureAwait(false);
                throw;
            }
        }

        // Reconcile existing queue POISON_MESSAGE_HANDLING outside the provisioning transaction and applock.
        await _reconciler.ReconcileModelAsync(
            connection,
            model,
            QueuePoisonHandlingReconciler.DefaultStartupTimeBudget,
            isBackgroundPass: false,
            cancellationToken).ConfigureAwait(false);

        return new TopologyProvisioningResult(
            ProvisioningMode.AutoCreate,
            readiness.DatabaseName,
            readiness.EngineEdition,
            readiness.ServiceBrokerGuid,
            TopologyModel.CurrentSchemaVersion,
            brokerGuidChanged);
    }

    private static async Task VerifyExistingSchemaCompatibilityAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schemaName,
        CancellationToken cancellationToken)
    {
        bool schemaVersionsExisted = await SchemaObjectExistsAsync(
            connection,
            transaction,
            TableExistsSql,
            schemaName,
            TopologyModel.SchemaVersionsTableName,
            cancellationToken).ConfigureAwait(false);

        if (!schemaVersionsExisted)
        {
            return;
        }

        int? existingMaxVersion = await ReadMaxSchemaVersionAsync(connection, transaction, schemaName, cancellationToken)
            .ConfigureAwait(false);

        if (existingMaxVersion is > TopologyModel.CurrentSchemaVersion)
        {
            throw new IncompatibleSchemaVersionException(existingMaxVersion.Value, TopologyModel.CurrentSchemaVersion);
        }
    }

    private static async Task ExecuteProvisioningDdlAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        ITopologyModel model,
        CancellationToken cancellationToken)
    {
        foreach (string statement in TopologyScriptGenerator.GenerateProvisioningStatements(model))
        {
            await using var ddlCommand = new SqlCommand(statement, connection, transaction);
            await ddlCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task PurgeBrokerStateTablesAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schemaName,
        CancellationToken cancellationToken)
    {
        string dialogPoolTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.DialogPoolTableName);
        string delayedRetryTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.DelayedRetryStateTableName);
        string scheduledMessagesTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.ScheduledMessagesTableName);
        string temporaryEndpointsTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.TemporaryEndpointsTableName);
        string recurringSchedulesTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.RecurringSchedulesTableName);
        string tSqlDialogPoolTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.TSqlDialogPoolTableName);
        await using var purgeCommand = new SqlCommand(
            $"DELETE FROM {dialogPoolTable};\nDELETE FROM {delayedRetryTable};\nDELETE FROM {scheduledMessagesTable};\nDELETE FROM {temporaryEndpointsTable};\nDELETE FROM {tSqlDialogPoolTable};\nUPDATE {recurringSchedulesTable} SET [ConversationHandle] = NULL;",
            connection,
            transaction);
        await purgeCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task SafeRollbackAsync(SqlTransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // Transaction already completed or rolled back by SQL Server.
        }
    }

    private static async Task AcquireProvisioningLockAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schemaName,
        int lockTimeoutMs,
        CancellationToken cancellationToken)
    {
        await using var lockCommand = new SqlCommand(AcquireProvisioningLockSql, connection, transaction);
        lockCommand.Parameters.Add("@Resource", SqlDbType.NVarChar, MaxLockResourceLength).Value = $"{ProvisioningLockResourcePrefix}{schemaName}";
        lockCommand.Parameters.Add("@LockTimeoutMs", SqlDbType.Int).Value = lockTimeoutMs;

        object? scalar = await lockCommand.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        int resultCode = Convert.ToInt32(scalar, System.Globalization.CultureInfo.InvariantCulture);
        if (resultCode < 0)
        {
            throw new ServiceBrokerConfigurationException(
                $"Failed to acquire exclusive ServiceBroker.NET provisioning lock (sp_getapplock returned {resultCode}).");
        }
    }

    private static async Task<bool> UpsertSchemaVersionAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schemaName,
        Guid currentBrokerGuid,
        CancellationToken cancellationToken)
    {
        string versionsTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.SchemaVersionsTableName);

        await using var latestGuidCmd = new SqlCommand(
            $"SELECT TOP (1) [ServiceBrokerGuid] FROM {versionsTable} ORDER BY [Version] DESC;",
            connection,
            transaction);
        object? latestGuidObj = await latestGuidCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        bool brokerGuidChanged = latestGuidObj is Guid latestStoredGuid && latestStoredGuid != currentBrokerGuid;

        await using var selectCmd = new SqlCommand(
            $"SELECT [ServiceBrokerGuid] FROM {versionsTable} WHERE [Version] = @Version;",
            connection,
            transaction);
        selectCmd.Parameters.Add("@Version", SqlDbType.Int).Value = TopologyModel.CurrentSchemaVersion;

        object? existingGuidObj = await selectCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        if (existingGuidObj is null or DBNull)
        {
            string insertSql = $"""
                INSERT INTO {versionsTable} ([Version], [Description], [LibraryVersion], [ServiceBrokerGuid], [AppliedAtUtc])
                VALUES (@Version, @Description, @LibraryVersion, @ServiceBrokerGuid, SYSUTCDATETIME());
                """;
            await using var insertCmd = new SqlCommand(insertSql, connection, transaction);
            insertCmd.Parameters.Add("@Version", SqlDbType.Int).Value = TopologyModel.CurrentSchemaVersion;
            insertCmd.Parameters.Add("@Description", SqlDbType.NVarChar, MaxDescriptionLength).Value = TopologyModel.CurrentSchemaDescription;
            insertCmd.Parameters.Add("@LibraryVersion", SqlDbType.NVarChar, MaxLibraryVersionLength).Value = TopologyModel.LibraryVersion;
            insertCmd.Parameters.Add("@ServiceBrokerGuid", SqlDbType.UniqueIdentifier).Value = currentBrokerGuid;
            await insertCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return brokerGuidChanged;
        }

        Guid storedGuid = (Guid)existingGuidObj;
        if (storedGuid != currentBrokerGuid)
        {
            string updateSql = $"""
                UPDATE {versionsTable}
                SET [ServiceBrokerGuid] = @ServiceBrokerGuid,
                    [LibraryVersion] = @LibraryVersion,
                    [AppliedAtUtc] = SYSUTCDATETIME()
                WHERE [Version] = @Version;
                """;
            await using var updateCmd = new SqlCommand(updateSql, connection, transaction);
            updateCmd.Parameters.Add("@Version", SqlDbType.Int).Value = TopologyModel.CurrentSchemaVersion;
            updateCmd.Parameters.Add("@LibraryVersion", SqlDbType.NVarChar, MaxLibraryVersionLength).Value = TopologyModel.LibraryVersion;
            updateCmd.Parameters.Add("@ServiceBrokerGuid", SqlDbType.UniqueIdentifier).Value = currentBrokerGuid;
            await updateCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }

        return brokerGuidChanged;
    }

    private static async Task<int?> ReadMaxSchemaVersionAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        CancellationToken cancellationToken)
    {
        string versionsTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.SchemaVersionsTableName);

        await using var cmd = new SqlCommand($"SELECT MAX([Version]) FROM {versionsTable};", connection, transaction);
        object? result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is null or DBNull ? null : Convert.ToInt32(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<bool> ExistsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string sql,
        string parameterName,
        string value,
        CancellationToken cancellationToken)
    {
        await using var cmd = new SqlCommand(sql, connection, transaction);
        cmd.Parameters.Add(parameterName, SqlDbType.NVarChar, MaxUriParameterLength).Value = value;
        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is not null and not DBNull;
    }

    private static async Task<bool> SchemaObjectExistsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string sql,
        string schemaName,
        string objectName,
        CancellationToken cancellationToken)
    {
        await using var cmd = new SqlCommand(sql, connection, transaction);
        cmd.Parameters.Add("@Schema", SqlDbType.NVarChar, MaxIdentifierLength).Value = schemaName;
        cmd.Parameters.Add("@Name", SqlDbType.NVarChar, MaxIdentifierLength).Value = objectName;
        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is not null and not DBNull;
    }

    private static async Task<bool> TableIndexExistsAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string schemaName,
        string tableName,
        string indexName,
        CancellationToken cancellationToken)
    {
        await using var cmd = new SqlCommand(IndexExistsSql, connection, transaction);
        cmd.Parameters.Add("@Schema", SqlDbType.NVarChar, MaxIdentifierLength).Value = schemaName;
        cmd.Parameters.Add("@Table", SqlDbType.NVarChar, MaxIdentifierLength).Value = tableName;
        cmd.Parameters.Add("@Name", SqlDbType.NVarChar, MaxIdentifierLength).Value = indexName;
        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is not null and not DBNull;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.QueuePoisonMessageHandlingMismatch,
        EventName = "QueuePoisonMessageHandlingMismatch",
        Level = LogLevel.Warning,
        Message = "Service Broker queue '{QueueName}' has POISON_MESSAGE_HANDLING={ActualStatus} but topology expects {ExpectedStatus} (ValidateOnly mode will not alter the queue). Run: {RemediationSql}")]
    private static partial void LogQueuePoisonMessageHandlingMismatch(
        ILogger logger,
        string queueName,
        string actualStatus,
        string expectedStatus,
        string remediationSql);

    private sealed record BrokerReadinessInfo(
        int EngineEdition,
        bool IsBrokerEnabled,
        Guid ServiceBrokerGuid,
        string DatabaseName,
        int? ProductMajorVersion,
        int? CompatibilityLevel);
}
