using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Summary of a completed topology readiness check, validation, or provisioning run.
/// </summary>
/// <param name="Mode">The provisioning mode executed.</param>
/// <param name="DatabaseName">The target SQL Server database name (or <see langword="null"/> if readiness check was skipped).</param>
/// <param name="EngineEdition">The SQL Server <c>EngineEdition</c> (or <see langword="null"/> if skipped).</param>
/// <param name="ServiceBrokerGuid">The database's <c>service_broker_guid</c> (or <see langword="null"/> if skipped).</param>
/// <param name="SchemaVersion">The verified or applied metadata schema version (or <see langword="null"/> in <see cref="ProvisioningMode.None"/>).</param>
/// <param name="BrokerGuidChanged">Indicates whether a <c>NEW_BROKER</c> restore was detected and stale dialog pool entries were cleared.</param>
public sealed record TopologyProvisioningResult(
    ProvisioningMode Mode,
    string? DatabaseName,
    int? EngineEdition,
    Guid? ServiceBrokerGuid,
    int? SchemaVersion,
    bool BrokerGuidChanged);

/// <summary>
/// Verifies SQL Server Service Broker readiness and executes <see cref="ProvisioningMode.AutoCreate"/>,
/// <see cref="ProvisioningMode.ValidateOnly"/>, or <see cref="ProvisioningMode.None"/> against SQL Server
/// (<c>FR-006</c>–<c>FR-009</c>, <c>NFR-009</c>, <c>ADR-006</c>).
/// </summary>
public sealed class TopologyProvisioner
{
    private const string LibraryVersion = "2.0.0";

    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly ILogger<TopologyProvisioner>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="TopologyProvisioner"/> class.
    /// </summary>
    /// <param name="connectionFactory">Factory creating SQL Server connections.</param>
    /// <param name="logger">Optional logger for provisioning diagnostics.</param>
    public TopologyProvisioner(
        ISqlConnectionFactory connectionFactory,
        ILogger<TopologyProvisioner>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        _connectionFactory = connectionFactory;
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
        EngineEditionValidator.Validate(readiness.EngineEdition, readiness.DatabaseName, _logger);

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
        const string sql = """
            SELECT
                CAST(SERVERPROPERTY('EngineEdition') AS INT) AS EngineEdition,
                d.is_broker_enabled,
                d.service_broker_guid,
                d.name AS DatabaseName
            FROM sys.databases AS d
            WHERE d.database_id = DB_ID();
            """;

        await using var command = new SqlCommand(sql, connection);
        await using SqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            throw new ServiceBrokerConfigurationException("Unable to read current database metadata from sys.databases.");
        }

        return new BrokerReadinessInfo(
            EngineEdition: reader.GetInt32(0),
            IsBrokerEnabled: reader.GetBoolean(1),
            ServiceBrokerGuid: reader.GetGuid(2),
            DatabaseName: reader.GetString(3));
    }

    private static async Task<TopologyProvisioningResult> ValidateOnlyAsync(
        SqlConnection connection,
        ITopologyModel model,
        BrokerReadinessInfo readiness,
        CancellationToken cancellationToken)
    {
        var missing = new List<string>();

        if (!await ExistsAsync(
                connection,
                null,
                "SELECT 1 FROM sys.schemas WHERE name = @Name;",
                "@Name",
                model.SchemaName,
                cancellationToken).ConfigureAwait(false))
        {
            missing.Add($"SCHEMA:[{model.SchemaName}]");
        }

        foreach (ServiceBrokerMessageTypeDefinition messageType in model.MessageTypes)
        {
            if (!await ExistsAsync(
                    connection,
                    null,
                    "SELECT 1 FROM sys.service_message_types WHERE name = @Name;",
                    "@Name",
                    messageType.Uri,
                    cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"MESSAGE TYPE:[{messageType.Uri}]");
            }
        }

        foreach (ServiceBrokerContractDefinition contract in model.Contracts)
        {
            if (!await ExistsAsync(
                    connection,
                    null,
                    "SELECT 1 FROM sys.service_contracts WHERE name = @Name;",
                    "@Name",
                    contract.Uri,
                    cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"CONTRACT:[{contract.Uri}]");
            }
        }

        bool schemaVersionsTableExists = false;
        foreach (string tableName in model.MetadataTables)
        {
            bool exists = await SchemaObjectExistsAsync(
                connection,
                null,
                "SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = @Name;",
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
        }

        foreach (ServiceBrokerQueueDefinition queue in model.Queues)
        {
            if (!await SchemaObjectExistsAsync(
                    connection,
                    null,
                    "SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = @Schema AND q.name = @Name;",
                    queue.SchemaName,
                    queue.QueueName,
                    cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"QUEUE:[{queue.SchemaName}].[{queue.QueueName}]");
            }
        }

        foreach (ServiceBrokerServiceDefinition service in model.Services)
        {
            if (!await ExistsAsync(
                    connection,
                    null,
                    "SELECT 1 FROM sys.services WHERE name = @Name;",
                    "@Name",
                    service.ServiceUri,
                    cancellationToken).ConfigureAwait(false))
            {
                missing.Add($"SERVICE:[{service.ServiceUri}]");
            }
        }

        int? appliedVersion = null;
        if (schemaVersionsTableExists)
        {
            appliedVersion = await ReadMaxSchemaVersionAsync(connection, null, model.SchemaName, cancellationToken)
                .ConfigureAwait(false);

            if (appliedVersion is > TopologyModel.CurrentSchemaVersion)
            {
                throw new IncompatibleSchemaVersionException(appliedVersion.Value, TopologyModel.CurrentSchemaVersion);
            }

            if (appliedVersion is null)
            {
                missing.Add($"SCHEMA VERSION:{TopologyModel.CurrentSchemaVersion}");
            }
        }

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

    private static async Task<TopologyProvisioningResult> AutoCreateAsync(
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

        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            await AcquireProvisioningLockAsync(connection, transaction, model.SchemaName, lockTimeoutMs, cancellationToken)
                .ConfigureAwait(false);

            bool schemaVersionsExisted = await SchemaObjectExistsAsync(
                connection,
                transaction,
                "SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = @Name;",
                model.SchemaName,
                TopologyModel.SchemaVersionsTableName,
                cancellationToken).ConfigureAwait(false);

            if (schemaVersionsExisted)
            {
                int? existingMaxVersion = await ReadMaxSchemaVersionAsync(connection, transaction, model.SchemaName, cancellationToken)
                    .ConfigureAwait(false);

                if (existingMaxVersion is > TopologyModel.CurrentSchemaVersion)
                {
                    throw new IncompatibleSchemaVersionException(existingMaxVersion.Value, TopologyModel.CurrentSchemaVersion);
                }
            }

            foreach (string statement in TopologyScriptGenerator.GenerateProvisioningStatements(model))
            {
                await using var ddlCommand = new SqlCommand(statement, connection, transaction);
                await ddlCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            bool brokerGuidChanged = await UpsertSchemaVersionAsync(
                connection,
                transaction,
                model.SchemaName,
                readiness.ServiceBrokerGuid,
                cancellationToken).ConfigureAwait(false);

            if (brokerGuidChanged)
            {
                string dialogPoolTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
                    model.SchemaName,
                    TopologyModel.DialogPoolTableName);
                string delayedRetryTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
                    model.SchemaName,
                    TopologyModel.DelayedRetryStateTableName);
                await using var purgeCommand = new SqlCommand(
                    $"DELETE FROM {dialogPoolTable};\nDELETE FROM {delayedRetryTable};",
                    connection,
                    transaction);
                await purgeCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

            return new TopologyProvisioningResult(
                ProvisioningMode.AutoCreate,
                readiness.DatabaseName,
                readiness.EngineEdition,
                readiness.ServiceBrokerGuid,
                TopologyModel.CurrentSchemaVersion,
                brokerGuidChanged);
        }
        catch
        {
            try
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (InvalidOperationException)
            {
                // Transaction already completed or rolled back by SQL Server.
            }

            throw;
        }
    }

    private static async Task AcquireProvisioningLockAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schemaName,
        int lockTimeoutMs,
        CancellationToken cancellationToken)
    {
        const string lockSql = """
            DECLARE @rc INT;
            EXEC @rc = sp_getapplock
                @Resource = @Resource,
                @LockMode = 'Exclusive',
                @LockOwner = 'Transaction',
                @LockTimeout = @LockTimeoutMs;
            SELECT @rc;
            """;

        await using var lockCommand = new SqlCommand(lockSql, connection, transaction);
        lockCommand.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = $"ServiceBroker.Net:Provisioning:{schemaName}";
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
            insertCmd.Parameters.Add("@Description", SqlDbType.NVarChar, 256).Value = "Initial ServiceBroker.NET v2.0 topology";
            insertCmd.Parameters.Add("@LibraryVersion", SqlDbType.NVarChar, 64).Value = LibraryVersion;
            insertCmd.Parameters.Add("@ServiceBrokerGuid", SqlDbType.UniqueIdentifier).Value = currentBrokerGuid;
            await insertCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return false;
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
            updateCmd.Parameters.Add("@LibraryVersion", SqlDbType.NVarChar, 64).Value = LibraryVersion;
            updateCmd.Parameters.Add("@ServiceBrokerGuid", SqlDbType.UniqueIdentifier).Value = currentBrokerGuid;
            await updateCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return true;
        }

        return false;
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
        cmd.Parameters.Add(parameterName, SqlDbType.NVarChar, 256).Value = value;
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
        cmd.Parameters.Add("@Schema", SqlDbType.NVarChar, 128).Value = schemaName;
        cmd.Parameters.Add("@Name", SqlDbType.NVarChar, 128).Value = objectName;
        object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is not null and not DBNull;
    }

    private sealed record BrokerReadinessInfo(
        int EngineEdition,
        bool IsBrokerEnabled,
        Guid ServiceBrokerGuid,
        string DatabaseName);
}
