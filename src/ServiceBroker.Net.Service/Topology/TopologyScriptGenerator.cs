using System.Globalization;
using System.Text;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Generates deterministic, idempotent, credential-free T-SQL provisioning and least-privilege grant scripts
/// from an <see cref="ITopologyModel"/> (<c>ADR-006</c>, <c>NFR-010</c>, <c>NFR-020</c>).
/// </summary>
public static class TopologyScriptGenerator
{
    private const int ProvisioningScriptInitialCapacity = 8192;
    private const int GrantScriptInitialCapacity = 1024;
    private const string PoisonStatusOn = "ON";
    private const string PoisonStatusOff = "OFF";

    /// <summary>
    /// Generates a complete, idempotent T-SQL deployment script executable repeatedly against SQL Server with zero side effects.
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <param name="grantRoleName">Optional SQL database role or user name to receive least-privilege runtime grants.</param>
    /// <param name="includeDlqReceiveGrant">Whether to include <c>GRANT RECEIVE</c> on DLQ queues when <paramref name="grantRoleName"/> is specified.</param>
    /// <param name="sqlProducerRoleName">Optional SQL database role or user name to receive <c>EXECUTE</c>-only grants on <c>sp_Send</c> and <c>sp_Publish</c>.</param>
    /// <returns>A deterministic, credential-free T-SQL script.</returns>
    public static string GenerateProvisioningScript(
        ITopologyModel model,
        string? grantRoleName = null,
        bool includeDlqReceiveGrant = true,
        string? sqlProducerRoleName = null)
    {
        ArgumentNullException.ThrowIfNull(model);

        var sb = new StringBuilder(ProvisioningScriptInitialCapacity);
        sb.AppendLine("-- =============================================================================");
        sb.AppendLine(CultureInfo.InvariantCulture, $"-- ServiceBroker.NET Idempotent Topology Provisioning Script (Schema v{TopologyModel.CurrentSchemaVersion})");
        sb.AppendLine("-- Safe to execute repeatedly; contains zero environment credentials.");
        sb.AppendLine("-- Target platform: SQL Server 2022+ / Azure SQL MI (COMPATIBILITY_LEVEL >= 160).");
        sb.AppendLine("-- Prerequisite: ALTER DATABASE [<DatabaseName>] SET ENABLE_BROKER;");
        sb.AppendLine("-- Run with: sqlcmd -b -i <script> (-b stops at the first error; without it later batches still run after a failure).");
        sb.AppendLine("-- =============================================================================");
        sb.AppendLine("SET NOCOUNT ON;");
        sb.AppendLine();

        IReadOnlyList<SqlBatchStatement> statements = BuildProvisioningBatchStatements(
            model,
            includeExistingQueuePoisonAlter: true);
        bool lastEndedWithGo = false;
        for (int i = 0; i < statements.Count; i++)
        {
            SqlBatchStatement statement = statements[i];

            if (i > 0 && statement.RequiresOwnBatch && !lastEndedWithGo)
            {
                sb.AppendLine("GO");
                sb.AppendLine();
            }

            sb.AppendLine(statement.Sql);
            if (statement.RequiresOwnBatch)
            {
                // Separate CREATE SCHEMA and CREATE OR ALTER PROCEDURE statements into dedicated batches.
                sb.AppendLine("GO");
                lastEndedWithGo = true;
            }
            else
            {
                lastEndedWithGo = false;
            }

            sb.AppendLine();
        }

        if (!lastEndedWithGo)
        {
            sb.AppendLine("GO");
            sb.AppendLine();
        }

        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(model.SchemaName);
        string versionsTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SchemaVersionsTableName);
        sb.AppendLine("-- Record Schema Version & current service_broker_guid");
        sb.AppendLine(string.Create(
            CultureInfo.InvariantCulture,
            $"IF NOT EXISTS (SELECT 1 FROM {versionsTable} WHERE [Version] = {TopologyModel.CurrentSchemaVersion})"));
        sb.AppendLine(CultureInfo.InvariantCulture, $"    AND {BuildBindingKeyInPrimaryKeyPredicate(model.SchemaName)}");
        sb.AppendLine("BEGIN");
        sb.AppendLine(string.Create(
            CultureInfo.InvariantCulture,
            $"    INSERT INTO {versionsTable} ([Version], [Description], [LibraryVersion], [ServiceBrokerGuid], [AppliedAtUtc])"));
        sb.AppendLine(string.Create(
            CultureInfo.InvariantCulture,
            $"    SELECT {TopologyModel.CurrentSchemaVersion}, N'{EscapeSqlStringLiteral(TopologyModel.CurrentSchemaDescription)}', N'{EscapeSqlStringLiteral(TopologyModel.LibraryVersion)}', d.service_broker_guid, SYSUTCDATETIME()"));
        sb.AppendLine("    FROM sys.databases AS d WHERE d.database_id = DB_ID();");
        sb.AppendLine("END;");
        sb.AppendLine();

        if (!string.IsNullOrWhiteSpace(grantRoleName))
        {
            sb.AppendLine(GenerateLeastPrivilegeGrantScript(model, grantRoleName, includeDlqReceiveGrant));
        }
        else
        {
            sb.AppendLine(CultureInfo.InvariantCulture, $"-- Topology schema: {escapedSchema}");
        }

        if (!string.IsNullOrWhiteSpace(sqlProducerRoleName))
        {
            sb.AppendLine();
            sb.AppendLine(GenerateSqlProducerGrantScript(model, sqlProducerRoleName));
        }

        return sb.ToString();
    }

    /// <summary>
    /// Generates least-privilege runtime <c>GRANT</c> statements for a SQL database role or principal (<c>SPEC-10</c>, <c>NFR-009</c>).
    /// Grants zero DDL permissions by default.
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <param name="roleName">The SQL database role or user identifier.</param>
    /// <param name="includeDlqReceiveGrant">Whether to grant <c>RECEIVE</c> on DLQ queues for Management API replay/peek.</param>
    /// <param name="includeTemporaryEndpointDdlGrants">Whether to include minimal DDL grants required when <c>AllowTemporaryEndpointDdl</c> is enabled.</param>
    /// <returns>Deterministic T-SQL <c>GRANT</c> statements.</returns>
    public static string GenerateLeastPrivilegeGrantScript(
        ITopologyModel model,
        string roleName,
        bool includeDlqReceiveGrant = true,
        bool includeTemporaryEndpointDdlGrants = false)
    {
        ArgumentNullException.ThrowIfNull(model);
        string validRole = SqlIdentifierValidator.ValidateSqlObjectName(roleName);
        string escapedRole = SqlIdentifierValidator.EscapeBracketIdentifier(validRole);
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(model.SchemaName);

        var sb = new StringBuilder(GrantScriptInitialCapacity);
        sb.AppendLine(CultureInfo.InvariantCulture, $"-- Least-Privilege Runtime Grants for {escapedRole} ({(includeTemporaryEndpointDdlGrants ? "With Minimal Temporary Endpoint DDL" : "Zero DDL Permissions")})");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.DialogPoolTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SubscriptionsTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.DelayedRetryStateTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.ScheduledMessagesTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.TemporaryEndpointsTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.RecurringSchedulesTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.TSqlDialogPoolTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SchemaVersionsTableName)} TO {escapedRole};");

        foreach (ServiceBrokerQueueDefinition queue in model.Queues)
        {
            bool isDlqQueue = TopologyModel.IsDeadLetterQueueName(queue.QueueName);
            if (isDlqQueue && !includeDlqReceiveGrant)
            {
                continue;
            }

            string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(queue.SchemaName, queue.QueueName);
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT RECEIVE ON {qualifiedQueue} TO {escapedRole};");
            if (isDlqQueue)
            {
                sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT ON {qualifiedQueue} TO {escapedRole};");
            }
        }

        foreach (ServiceBrokerServiceDefinition service in model.Services)
        {
            string escapedService = SqlIdentifierValidator.EscapeBracketIdentifier(service.ServiceUri);
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SEND ON SERVICE::{escapedService} TO {escapedRole};");
        }

        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT VIEW DEFINITION ON SCHEMA::{escapedSchema} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT VIEW DEFINITION ON OBJECT::{SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.MatchRoutingKeyFunctionName)} TO {escapedRole};");
        foreach (ServiceBrokerMessageTypeDefinition messageType in model.MessageTypes)
        {
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT VIEW DEFINITION ON MESSAGE TYPE::{SqlIdentifierValidator.EscapeBracketIdentifier(messageType.Uri)} TO {escapedRole};");
        }

        foreach (ServiceBrokerContractDefinition contract in model.Contracts)
        {
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT VIEW DEFINITION ON CONTRACT::{SqlIdentifierValidator.EscapeBracketIdentifier(contract.Uri)} TO {escapedRole};");
        }

        foreach (ServiceBrokerServiceDefinition service in model.Services)
        {
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT VIEW DEFINITION ON SERVICE::{SqlIdentifierValidator.EscapeBracketIdentifier(service.ServiceUri)} TO {escapedRole};");
        }

        if (includeTemporaryEndpointDdlGrants)
        {
            sb.AppendLine();
            sb.AppendLine("-- Optional minimal DDL grants for temporary fan-out endpoints (AllowTemporaryEndpointDdl = true)");
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT CREATE QUEUE TO {escapedRole};");
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT CREATE SERVICE TO {escapedRole};");
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT ALTER ON SCHEMA::{escapedSchema} TO {escapedRole};");
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT REFERENCES ON CONTRACT::{SqlIdentifierValidator.EscapeBracketIdentifier(model.MessagingContractUri)} TO {escapedRole};");
            sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT REFERENCES ON CONTRACT::{SqlIdentifierValidator.EscapeBracketIdentifier(model.DlqContractUri)} TO {escapedRole};");
        }

        return sb.ToString();
    }

    /// <summary>
    /// Generates least-privilege <c>EXECUTE</c>-only grants for a T-SQL producer database role or principal.
    /// Grants strictly <c>EXECUTE</c> on <c>sp_Send</c> and <c>sp_Publish</c> with zero <c>RECEIVE</c>,
    /// zero DDL, and zero direct table or service grants.
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <param name="producerRoleName">The SQL database role or user identifier (default <c>sb_sql_producer</c>).</param>
    /// <returns>Deterministic T-SQL <c>GRANT EXECUTE</c> statements.</returns>
    public static string GenerateSqlProducerGrantScript(
        ITopologyModel model,
        string producerRoleName = TopologyModel.DefaultSqlProducerRoleName)
    {
        ArgumentNullException.ThrowIfNull(model);
        string validRole = SqlIdentifierValidator.ValidateSqlObjectName(producerRoleName);
        string escapedRole = SqlIdentifierValidator.EscapeBracketIdentifier(validRole);
        string sendProc = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SendStoredProcedureName);
        string publishProc = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.PublishStoredProcedureName);

        var sb = new StringBuilder(256);
        sb.AppendLine(CultureInfo.InvariantCulture, $"-- Least-Privilege T-SQL Producer Grants for {escapedRole} (EXECUTE Only)");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT EXECUTE ON {sendProc} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT EXECUTE ON {publishProc} TO {escapedRole};");
        return sb.ToString();
    }

    /// <summary>
    /// Returns the ordered sequence of idempotent DDL statements executed by <see cref="TopologyProvisioner"/>
    /// inside its provisioning transaction (<c>ADR-006</c>). Existing queue <c>POISON_MESSAGE_HANDLING</c>
    /// changes are intentionally excluded so <c>AutoCreate</c> reconciles them out-of-transaction with a short lock timeout.
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <returns>An ordered list of idempotent T-SQL DDL statements.</returns>
    public static IReadOnlyList<string> GenerateProvisioningStatements(ITopologyModel model)
    {
        ArgumentNullException.ThrowIfNull(model);

        return BuildProvisioningBatchStatements(model, includeExistingQueuePoisonAlter: false)
            .Select(static s => s.Sql)
            .ToArray();
    }

    /// <summary>
    /// Builds an idempotent <c>ALTER QUEUE</c> statement that updates only <c>POISON_MESSAGE_HANDLING</c>
    /// without altering queue <c>STATUS</c> (so a disabled queue stays disabled).
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The target queue object name.</param>
    /// <param name="enableNativePoisonMessageHandling">Desired native poison-message handling setting.</param>
    /// <returns>A validated T-SQL <c>ALTER QUEUE</c> statement.</returns>
    public static string BuildAlterQueuePoisonMessageHandlingStatement(
        string schemaName,
        string queueName,
        bool enableNativePoisonMessageHandling)
    {
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
        string poisonStatus = enableNativePoisonMessageHandling ? PoisonStatusOn : PoisonStatusOff;
        return $"ALTER QUEUE {qualifiedQueue} WITH POISON_MESSAGE_HANDLING (STATUS = {poisonStatus});";
    }

    private static List<SqlBatchStatement> BuildProvisioningBatchStatements(
        ITopologyModel model,
        bool includeExistingQueuePoisonAlter)
    {
        var statements = new List<SqlBatchStatement>();
        string schemaLiteral = EscapeSqlStringLiteral(model.SchemaName);
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(model.SchemaName);

        // 1. Schema (CREATE SCHEMA must run as its own batch via EXEC inside conditional block)
        statements.Add(new SqlBatchStatement(
            $"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{schemaLiteral}')\n    EXEC(N'CREATE SCHEMA {EscapeSqlStringLiteral(escapedSchema)};');",
            RequiresOwnBatch: true));

        // 2. Message Types (VALIDATION = NONE per ADR-002)
        foreach (ServiceBrokerMessageTypeDefinition messageType in model.MessageTypes)
        {
            string uriLiteral = EscapeSqlStringLiteral(messageType.Uri);
            string escapedUri = SqlIdentifierValidator.EscapeBracketIdentifier(messageType.Uri);
            string validation = ValidateMessageTypeValidation(messageType.Validation);
            statements.Add(new SqlBatchStatement(
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_message_types WHERE name = N'{uriLiteral}')\n    CREATE MESSAGE TYPE {escapedUri} VALIDATION = {validation};",
                RequiresOwnBatch: false));
        }

        // 3. Immutable v1 Contracts (ADR-002)
        foreach (ServiceBrokerContractDefinition contract in model.Contracts)
        {
            string uriLiteral = EscapeSqlStringLiteral(contract.Uri);
            string escapedUri = SqlIdentifierValidator.EscapeBracketIdentifier(contract.Uri);
            string bindings = string.Join(
                ",\n        ",
                contract.MessageBindings.Select(static b =>
                    $"{SqlIdentifierValidator.EscapeBracketIdentifier(b.MessageTypeUri)} SENT BY {ValidateContractSentBy(b.SentBy)}"));

            statements.Add(new SqlBatchStatement(
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_contracts WHERE name = N'{uriLiteral}')\n    CREATE CONTRACT {escapedUri} (\n        {bindings}\n    );",
                RequiresOwnBatch: false));
        }

        // 4. Eight Permitted Non-Queue Operational Metadata Tables (ADR-001)
        statements.Add(new SqlBatchStatement(BuildSchemaVersionsTableSql(model.SchemaName), RequiresOwnBatch: false));
        statements.Add(new SqlBatchStatement(BuildSubscriptionsTableSql(model.SchemaName), RequiresOwnBatch: false));
        statements.Add(new SqlBatchStatement(BuildDialogPoolTableSql(model.SchemaName), RequiresOwnBatch: false));
        statements.Add(new SqlBatchStatement(BuildDelayedRetryStateTableSql(model.SchemaName), RequiresOwnBatch: false));
        statements.Add(new SqlBatchStatement(BuildScheduledMessagesTableSql(model.SchemaName), RequiresOwnBatch: false));
        statements.Add(new SqlBatchStatement(BuildTemporaryEndpointsTableSql(model.SchemaName), RequiresOwnBatch: false));
        statements.Add(new SqlBatchStatement(BuildRecurringSchedulesTableSql(model.SchemaName), RequiresOwnBatch: false));
        statements.Add(new SqlBatchStatement(BuildTSqlDialogPoolTableSql(model.SchemaName), RequiresOwnBatch: false));

        // 5. Native Service Broker Queues (STATUS = ON, RETENTION = OFF, NO ACTIVATION per ADR-010)
        foreach (ServiceBrokerQueueDefinition queue in model.Queues)
        {
            string queueSchemaLiteral = EscapeSqlStringLiteral(queue.SchemaName);
            string queueNameLiteral = EscapeSqlStringLiteral(queue.QueueName);
            string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(queue.SchemaName, queue.QueueName);
            string poisonStatus = queue.EnableNativePoisonMessageHandling ? PoisonStatusOn : PoisonStatusOff;
            int expectedPoisonBit = queue.EnableNativePoisonMessageHandling ? 1 : 0;
            string createStatement =
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{queueSchemaLiteral}' AND q.name = N'{queueNameLiteral}')\n    CREATE QUEUE {qualifiedQueue} WITH STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = {poisonStatus});";

            string queueSql = includeExistingQueuePoisonAlter
                ? string.Create(
                    CultureInfo.InvariantCulture,
                    $"{createStatement}\nELSE IF EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{queueSchemaLiteral}' AND q.name = N'{queueNameLiteral}' AND q.is_poison_message_handling_enabled <> {expectedPoisonBit})\n    {BuildAlterQueuePoisonMessageHandlingStatement(queue.SchemaName, queue.QueueName, queue.EnableNativePoisonMessageHandling)}")
                : createStatement;

            statements.Add(new SqlBatchStatement(queueSql, RequiresOwnBatch: false));
        }

        // 6. Native Service Broker Services
        foreach (ServiceBrokerServiceDefinition service in model.Services)
        {
            string serviceUriLiteral = EscapeSqlStringLiteral(service.ServiceUri);
            string escapedServiceUri = SqlIdentifierValidator.EscapeBracketIdentifier(service.ServiceUri);
            string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(service.QueueSchemaName, service.QueueName);
            string contractList = string.Join(
                ", ",
                service.ContractUris.Select(SqlIdentifierValidator.EscapeBracketIdentifier));

            statements.Add(new SqlBatchStatement(
                $"IF NOT EXISTS (SELECT 1 FROM sys.services WHERE name = N'{serviceUriLiteral}')\n    CREATE SERVICE {escapedServiceUri} ON QUEUE {qualifiedQueue} ({contractList});",
                RequiresOwnBatch: false));
        }

        // 7. Native T-SQL Enqueue Bridge (CREATE OR ALTER preserves existing grants); sp_Publish calls the function
        statements.Add(new SqlBatchStatement(TSqlBridgeProcedureScriptBuilder.BuildMatchRoutingKeyFunctionSql(model), RequiresOwnBatch: true));
        statements.Add(new SqlBatchStatement(TSqlBridgeProcedureScriptBuilder.BuildSendStoredProcedureSql(model), RequiresOwnBatch: true));
        statements.Add(new SqlBatchStatement(TSqlBridgeProcedureScriptBuilder.BuildPublishStoredProcedureSql(model), RequiresOwnBatch: true));

        return statements;
    }

    /// <summary>
    /// Generates the T-SQL DDL statements required to create a dynamic per-instance reply queue and service.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The reply queue object name.</param>
    /// <param name="serviceUri">The reply Service Broker service URI.</param>
    /// <param name="contractUri">The Service Broker messaging contract URI.</param>
    /// <returns>An ordered two-element list containing the <c>CREATE QUEUE</c> and <c>CREATE SERVICE</c> statements.</returns>
    public static IReadOnlyList<string> GenerateDynamicReplyCreateStatements(
        string schemaName,
        string queueName,
        string serviceUri,
        string contractUri)
    {
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
        string escapedService = SqlIdentifierValidator.EscapeBracketIdentifier(serviceUri);
        string escapedContract = SqlIdentifierValidator.EscapeBracketIdentifier(contractUri);

        return
        [
            $"CREATE QUEUE {qualifiedQueue} WITH STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = ON);",
            $"CREATE SERVICE {escapedService} ON QUEUE {qualifiedQueue} ({escapedContract});",
        ];
    }

    /// <summary>
    /// Generates an idempotent guarded T-SQL script that drops a dynamic reply service and queue if they exist.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The reply queue object name.</param>
    /// <param name="serviceUri">The reply Service Broker service URI.</param>
    /// <returns>An idempotent <c>IF EXISTS ... DROP SERVICE / DROP QUEUE</c> script.</returns>
    public static string GenerateDynamicReplyDropStatement(
        string schemaName,
        string queueName,
        string serviceUri)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validQueue = SqlIdentifierValidator.ValidateSqlObjectName(queueName);
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, validQueue);
        string escapedService = SqlIdentifierValidator.EscapeBracketIdentifier(serviceUri);
        string escapedSchemaLit = EscapeSqlStringLiteral(validSchema);
        string escapedQueueLit = EscapeSqlStringLiteral(validQueue);
        string escapedServiceLit = EscapeSqlStringLiteral(serviceUri);

        return $"""
            IF EXISTS (SELECT 1 FROM sys.services WHERE name = N'{escapedServiceLit}')
                DROP SERVICE {escapedService};
            IF EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{escapedSchemaLit}' AND q.name = N'{escapedQueueLit}')
                DROP QUEUE {qualifiedQueue};
            """;
    }

    /// <summary>
    /// Generates idempotent T-SQL DDL statements to create a temporary fan-out endpoint's queue and service
    /// (plus an optional paired DLQ queue and service).
    /// </summary>
    /// <param name="model">The durable topology model supplying schema and contract URIs.</param>
    /// <param name="endpoint">The validated temporary endpoint topology model.</param>
    /// <returns>Ordered idempotent DDL statements for provisioning the temporary endpoint.</returns>
    public static IReadOnlyList<string> GenerateTemporaryEndpointCreateStatements(
        ITopologyModel model,
        EndpointTopologyModel endpoint)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(endpoint);

        string schemaLiteral = EscapeSqlStringLiteral(model.SchemaName);
        string queueNameLiteral = EscapeSqlStringLiteral(endpoint.QueueName);
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, endpoint.QueueName);
        string poisonStatus = endpoint.EnableNativePoisonMessageHandling ? PoisonStatusOn : PoisonStatusOff;
        int expectedPoisonBit = endpoint.EnableNativePoisonMessageHandling ? 1 : 0;
        string serviceUriLiteral = EscapeSqlStringLiteral(endpoint.ServiceUri);
        string escapedServiceUri = SqlIdentifierValidator.EscapeBracketIdentifier(endpoint.ServiceUri);
        string escapedMessagingContract = SqlIdentifierValidator.EscapeBracketIdentifier(model.MessagingContractUri);

        var statements = new List<string>(4)
        {
            string.Create(
                CultureInfo.InvariantCulture,
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND q.name = N'{queueNameLiteral}')\n    CREATE QUEUE {qualifiedQueue} WITH STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = {poisonStatus});\nELSE IF EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND q.name = N'{queueNameLiteral}' AND q.is_poison_message_handling_enabled <> {expectedPoisonBit})\n    ALTER QUEUE {qualifiedQueue} WITH POISON_MESSAGE_HANDLING (STATUS = {poisonStatus});"),
            $"IF NOT EXISTS (SELECT 1 FROM sys.services WHERE name = N'{serviceUriLiteral}')\n    CREATE SERVICE {escapedServiceUri} ON QUEUE {qualifiedQueue} ({escapedMessagingContract});",
        };

        if (endpoint.HasDeadLetterQueue)
        {
            string dlqNameLiteral = EscapeSqlStringLiteral(endpoint.DeadLetterQueueName);
            string qualifiedDlq = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, endpoint.DeadLetterQueueName);
            string dlqServiceLiteral = EscapeSqlStringLiteral(endpoint.DeadLetterServiceUri);
            string escapedDlqService = SqlIdentifierValidator.EscapeBracketIdentifier(endpoint.DeadLetterServiceUri);
            string escapedDlqContract = SqlIdentifierValidator.EscapeBracketIdentifier(model.DlqContractUri);

            statements.Add(
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND q.name = N'{dlqNameLiteral}')\n    CREATE QUEUE {qualifiedDlq} WITH STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = ON);\nELSE IF EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND q.name = N'{dlqNameLiteral}' AND q.is_poison_message_handling_enabled <> 1)\n    ALTER QUEUE {qualifiedDlq} WITH POISON_MESSAGE_HANDLING (STATUS = ON);");
            statements.Add(
                $"IF NOT EXISTS (SELECT 1 FROM sys.services WHERE name = N'{dlqServiceLiteral}')\n    CREATE SERVICE {escapedDlqService} ON QUEUE {qualifiedDlq} ({escapedDlqContract});");
        }

        return statements;
    }

    /// <summary>
    /// Generates an idempotent T-SQL script that drops a temporary endpoint's service(s) and queue(s)
    /// under <c>SET LOCK_TIMEOUT 3000;</c> so lock contention fails fast instead of blocking.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The primary temporary queue name.</param>
    /// <param name="serviceUri">The primary temporary Service Broker service URI.</param>
    /// <param name="deadLetterQueueName">Optional paired DLQ queue name.</param>
    /// <param name="deadLetterServiceUri">Optional paired DLQ Service Broker service URI.</param>
    /// <returns>An idempotent guarded drop script.</returns>
    public static string GenerateTemporaryEndpointDropStatement(
        string schemaName,
        string queueName,
        string serviceUri,
        string? deadLetterQueueName = null,
        string? deadLetterServiceUri = null)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validQueue = SqlIdentifierValidator.ValidateSqlObjectName(queueName);
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, validQueue);
        string escapedService = SqlIdentifierValidator.EscapeBracketIdentifier(serviceUri);
        string schemaLit = EscapeSqlStringLiteral(validSchema);
        string queueLit = EscapeSqlStringLiteral(validQueue);
        string serviceLit = EscapeSqlStringLiteral(serviceUri);

        var sb = new StringBuilder(512);
        sb.AppendLine("SET LOCK_TIMEOUT 3000;");
        sb.AppendLine(CultureInfo.InvariantCulture, $"IF EXISTS (SELECT 1 FROM sys.services WHERE name = N'{serviceLit}')");
        sb.AppendLine(CultureInfo.InvariantCulture, $"    DROP SERVICE {escapedService};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"IF EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{schemaLit}' AND q.name = N'{queueLit}')");
        sb.AppendLine(CultureInfo.InvariantCulture, $"    DROP QUEUE {qualifiedQueue};");

        if (!string.IsNullOrWhiteSpace(deadLetterServiceUri) && !string.IsNullOrWhiteSpace(deadLetterQueueName))
        {
            string validDlqQueue = SqlIdentifierValidator.ValidateSqlObjectName(deadLetterQueueName);
            string qualifiedDlqQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, validDlqQueue);
            string escapedDlqService = SqlIdentifierValidator.EscapeBracketIdentifier(deadLetterServiceUri);
            string dlqQueueLit = EscapeSqlStringLiteral(validDlqQueue);
            string dlqServiceLit = EscapeSqlStringLiteral(deadLetterServiceUri);

            sb.AppendLine(CultureInfo.InvariantCulture, $"IF EXISTS (SELECT 1 FROM sys.services WHERE name = N'{dlqServiceLit}')");
            sb.AppendLine(CultureInfo.InvariantCulture, $"    DROP SERVICE {escapedDlqService};");
            sb.AppendLine(CultureInfo.InvariantCulture, $"IF EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{schemaLit}' AND q.name = N'{dlqQueueLit}')");
            sb.AppendLine(CultureInfo.InvariantCulture, $"    DROP QUEUE {qualifiedDlqQueue};");
        }

        return sb.ToString();
    }

    private static string BuildTSqlDialogPoolTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.TSqlDialogPoolTableName}");

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.TSqlDialogPoolTableName}')
            CREATE TABLE {tableName} (
                [TargetService]      NVARCHAR(256)    NOT NULL,
                [SlotIndex]          INT              NOT NULL,
                [ConversationHandle] UNIQUEIDENTIFIER NOT NULL,
                [CreatedAtUtc]       DATETIME2(3)     NOT NULL,
                [ExpiresAtUtc]       DATETIME2(3)     NOT NULL,
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([TargetService], [SlotIndex])
            );
            """;
    }

    private static string BuildRecurringSchedulesTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.RecurringSchedulesTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.RecurringSchedulesTableName}");
        string uxNameRaw = TopologyModel.FormatRecurringConversationHandleIndexName(schemaName);
        string uxNameLiteral = EscapeSqlStringLiteral(uxNameRaw);
        string uxName = SqlIdentifierValidator.EscapeBracketIdentifier(uxNameRaw);
        string ixNameRaw = TopologyModel.FormatRecurringListingIndexName(schemaName);
        string ixNameLiteral = EscapeSqlStringLiteral(ixNameRaw);
        string ixName = SqlIdentifierValidator.EscapeBracketIdentifier(ixNameRaw);

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.RecurringSchedulesTableName}')
            CREATE TABLE {tableName} (
                [ScheduleKey]        NVARCHAR(128)    NOT NULL,
                [ConversationHandle] UNIQUEIDENTIFIER NULL,
                [Origin]             TINYINT          NOT NULL DEFAULT (0),
                [CronExpression]     NVARCHAR(128)    NOT NULL,
                [TimeZoneId]         NVARCHAR(128)    NOT NULL,
                [MisfirePolicy]      TINYINT          NOT NULL DEFAULT (0),
                [OperationKind]      TINYINT          NOT NULL,
                [TargetEndpoint]     NVARCHAR(128)    NULL,
                [PartitionKey]       NVARCHAR(256)    NULL,
                [MessageTypesJson]   NVARCHAR(MAX)    NULL,
                [EnvelopeJsonUtf8]   VARBINARY(MAX)   NOT NULL,
                [TimeToLiveMs]       BIGINT           NULL,
                [IsPaused]           BIT              NOT NULL DEFAULT (0),
                [NextFireTimeUtc]    DATETIME2(3)     NULL,
                [LastFireTimeUtc]    DATETIME2(3)     NULL,
                [TotalFireCount]     BIGINT           NOT NULL DEFAULT (0),
                [CreatedAtUtc]       DATETIME2(3)     NOT NULL,
                [UpdatedAtUtc]       DATETIME2(3)     NOT NULL,
                [RowVersion]         ROWVERSION       NOT NULL,
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([ScheduleKey])
            );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.RecurringSchedulesTableName}' AND i.name = N'{uxNameLiteral}')
                CREATE UNIQUE NONCLUSTERED INDEX {uxName}
                ON {tableName} ([ConversationHandle])
                WHERE [ConversationHandle] IS NOT NULL;
            IF NOT EXISTS (SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.RecurringSchedulesTableName}' AND i.name = N'{ixNameLiteral}')
                CREATE NONCLUSTERED INDEX {ixName}
                ON {tableName} ([IsPaused], [NextFireTimeUtc] ASC)
                INCLUDE ([ScheduleKey], [Origin], [CronExpression], [TimeZoneId], [MisfirePolicy], [OperationKind], [TargetEndpoint], [PartitionKey], [TimeToLiveMs], [LastFireTimeUtc], [TotalFireCount], [CreatedAtUtc], [UpdatedAtUtc]);
            """;
    }

    private static string BuildTemporaryEndpointsTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TemporaryEndpointsTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.TemporaryEndpointsTableName}");
        string ixNameLiteral = EscapeSqlStringLiteral($"IX_{schemaName}_{TopologyModel.TemporaryEndpointsTableName}_State_ExpiresAtUtc");
        string ixName = SqlIdentifierValidator.EscapeBracketIdentifier($"IX_{schemaName}_{TopologyModel.TemporaryEndpointsTableName}_State_ExpiresAtUtc");

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.TemporaryEndpointsTableName}')
            CREATE TABLE {tableName} (
                [EndpointName]          NVARCHAR(128) NOT NULL,
                [QueueName]             NVARCHAR(128) NOT NULL,
                [ServiceName]           NVARCHAR(256) NOT NULL,
                [DeadLetterQueueName]   NVARCHAR(128) NULL,
                [DeadLetterServiceName] NVARCHAR(256) NULL,
                [OwnerInstanceId]       NVARCHAR(128) NOT NULL,
                [OwnerPrincipalId]      NVARCHAR(256) NULL,
                [ApplicationName]       NVARCHAR(128) NOT NULL,
                [OrphanTtlSeconds]      INT           NOT NULL,
                [State]                 TINYINT       NOT NULL DEFAULT (0),
                [CreatedAtUtc]          DATETIME2(3)  NOT NULL,
                [LastHeartbeatUtc]      DATETIME2(3)  NOT NULL,
                [ExpiresAtUtc]          DATETIME2(3)  NOT NULL,
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([EndpointName])
            );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.TemporaryEndpointsTableName}' AND i.name = N'{ixNameLiteral}')
                CREATE NONCLUSTERED INDEX {ixName}
                ON {tableName} ([State], [ExpiresAtUtc] ASC)
                INCLUDE ([EndpointName], [QueueName], [ServiceName], [DeadLetterQueueName], [DeadLetterServiceName], [OwnerInstanceId]);
            """;
    }

    private static string BuildSchemaVersionsTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SchemaVersionsTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.SchemaVersionsTableName}");

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.SchemaVersionsTableName}')
            CREATE TABLE {tableName} (
                [Version]           INT              NOT NULL,
                [Description]       NVARCHAR(256)    NOT NULL,
                [LibraryVersion]    NVARCHAR(64)     NOT NULL,
                [ServiceBrokerGuid] UNIQUEIDENTIFIER NOT NULL,
                [AppliedAtUtc]      DATETIME2(3)     NOT NULL DEFAULT (SYSUTCDATETIME()),
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([Version])
            );
            """;
    }

    /// <summary>
    /// Builds the predicate that proves that the schema v6 primary key swap succeeded.
    /// </summary>
    private static string BuildBindingKeyInPrimaryKeyPredicate(string schemaName) =>
        $"""
        EXISTS (
                SELECT 1
                FROM sys.indexes AS i
                INNER JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                INNER JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'{EscapeSqlStringLiteral(SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName))}') AND i.is_primary_key = 1 AND c.name = N'BindingKey')
        """;

    private static string BuildSubscriptionsTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.SubscriptionsTableName}");
        string tableLiteral = EscapeSqlStringLiteral(tableName);

        // XACT_ABORT and the nested transaction keep the table from ending up without a primary key when the swap fails,
        // also when the generated script runs outside a transaction. EXEC limits the SET option to the swap.
        string swapPrimaryKeyLiteral = EscapeSqlStringLiteral($"""
            SET XACT_ABORT ON;
            BEGIN TRANSACTION;
            IF OBJECT_ID(N'{EscapeSqlStringLiteral($"{SqlIdentifierValidator.EscapeBracketIdentifier(schemaName)}.{pkName}")}', N'PK') IS NOT NULL
                ALTER TABLE {tableName} DROP CONSTRAINT {pkName};
            ALTER TABLE {tableName} ADD CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService], [BindingKey]);
            COMMIT TRANSACTION;
            """);

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.SubscriptionsTableName}')
            CREATE TABLE {tableName} (
                [MessageType]       NVARCHAR(256) NOT NULL,
                [SubscriberService] NVARCHAR(256) NOT NULL,
                [EndpointName]      NVARCHAR(128) NOT NULL,
                [RegisteredAtUtc]   DATETIME2(3)  NOT NULL,
                [LastSeenAtUtc]     DATETIME2(3)  NOT NULL,
                [BindingKey]        NVARCHAR(64)  NOT NULL DEFAULT (N''),
                [RoutingKeyPattern] NVARCHAR(256) NULL,
                [HeaderFiltersJson] NVARCHAR(MAX) NULL,
                [MatchAllHeaders]   BIT           NOT NULL DEFAULT (1),
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService], [BindingKey])
            );

            -- In-place upgrade from schema v5; existing rows become unfiltered bindings.
            IF COL_LENGTH(N'{tableLiteral}', N'BindingKey') IS NULL
                ALTER TABLE {tableName} ADD [BindingKey] NVARCHAR(64) NOT NULL DEFAULT (N'');
            IF COL_LENGTH(N'{tableLiteral}', N'RoutingKeyPattern') IS NULL
                ALTER TABLE {tableName} ADD [RoutingKeyPattern] NVARCHAR(256) NULL;
            IF COL_LENGTH(N'{tableLiteral}', N'HeaderFiltersJson') IS NULL
                ALTER TABLE {tableName} ADD [HeaderFiltersJson] NVARCHAR(MAX) NULL;
            IF COL_LENGTH(N'{tableLiteral}', N'MatchAllHeaders') IS NULL
                ALTER TABLE {tableName} ADD [MatchAllHeaders] BIT NOT NULL DEFAULT (1);

            IF NOT {BuildBindingKeyInPrimaryKeyPredicate(schemaName)}
                EXEC(N'{swapPrimaryKeyLiteral}');
            """;
    }

    private static string BuildDialogPoolTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DialogPoolTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.DialogPoolTableName}");

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.DialogPoolTableName}')
            CREATE TABLE {tableName} (
                [InitiatorService]   NVARCHAR(256)    NOT NULL,
                [TargetService]      NVARCHAR(256)    NOT NULL,
                [SlotIndex]          INT              NOT NULL,
                [ConversationHandle] UNIQUEIDENTIFIER NOT NULL,
                [CreatedAtUtc]       DATETIME2(3)     NOT NULL,
                [ExpiresAtUtc]       DATETIME2(3)     NOT NULL,
                [MessageCount]       BIGINT           NOT NULL DEFAULT (0),
                [State]              TINYINT          NOT NULL DEFAULT (1),
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([InitiatorService], [TargetService], [SlotIndex])
            );
            """;
    }

    private static string BuildDelayedRetryStateTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DelayedRetryStateTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.DelayedRetryStateTableName}");

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.DelayedRetryStateTableName}')
            CREATE TABLE {tableName} (
                [ConversationHandle] UNIQUEIDENTIFIER NOT NULL,
                [TargetService]      NVARCHAR(256)    NOT NULL,
                [PartitionKey]       NVARCHAR(256)    NULL,
                [EnvelopeBody]       VARBINARY(MAX)   NOT NULL,
                [ScheduledAtUtc]     DATETIME2(3)     NOT NULL,
                [DueAtUtc]           DATETIME2(3)     NOT NULL,
                [AttemptNumber]      INT              NOT NULL,
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([ConversationHandle])
            );
            """;
    }

    private static string BuildScheduledMessagesTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.ScheduledMessagesTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.ScheduledMessagesTableName}");
        string uqName = SqlIdentifierValidator.EscapeBracketIdentifier($"UQ_{schemaName}_{TopologyModel.ScheduledMessagesTableName}_ConversationHandle");
        string ixNameLiteral = EscapeSqlStringLiteral($"IX_{schemaName}_{TopologyModel.ScheduledMessagesTableName}_Status_ScheduledEnqueueTimeUtc");
        string ixName = SqlIdentifierValidator.EscapeBracketIdentifier($"IX_{schemaName}_{TopologyModel.ScheduledMessagesTableName}_Status_ScheduledEnqueueTimeUtc");

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.ScheduledMessagesTableName}')
            CREATE TABLE {tableName} (
                [TokenId]                 UNIQUEIDENTIFIER NOT NULL,
                [ConversationHandle]      UNIQUEIDENTIFIER NOT NULL,
                [OperationKind]           TINYINT          NOT NULL,
                [TargetEndpoint]          NVARCHAR(128)    NULL,
                [PartitionKey]            NVARCHAR(256)    NULL,
                [MessageTypesJson]        NVARCHAR(MAX)    NULL,
                [EnvelopeJsonUtf8]        VARBINARY(MAX)   NOT NULL,
                [ScheduledEnqueueTimeUtc] DATETIME2(3)     NOT NULL,
                [Status]                  TINYINT          NOT NULL DEFAULT (0),
                [CreatedAtUtc]            DATETIME2(3)     NOT NULL,
                [DispatchedAtUtc]         DATETIME2(3)     NULL,
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([TokenId]),
                CONSTRAINT {uqName} UNIQUE NONCLUSTERED ([ConversationHandle])
            );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.ScheduledMessagesTableName}' AND i.name = N'{ixNameLiteral}')
                CREATE NONCLUSTERED INDEX {ixName}
                ON {tableName} ([Status], [ScheduledEnqueueTimeUtc] ASC)
                INCLUDE ([TokenId], [OperationKind], [TargetEndpoint], [PartitionKey], [CreatedAtUtc], [DispatchedAtUtc]);
            """;
    }

    private static string ValidateMessageTypeValidation(string validation)
    {
        if (string.IsNullOrWhiteSpace(validation))
        {
            throw new ServiceBrokerConfigurationException("MessageType Validation mode cannot be empty.");
        }

        string normalized = validation.Trim().ToUpperInvariant();
        return normalized switch
        {
            TopologyModel.ValidationNone or TopologyModel.ValidationEmpty or TopologyModel.ValidationWellFormedXml => normalized,
            _ => throw new ServiceBrokerConfigurationException(
                $"Unsupported Service Broker MESSAGE TYPE VALIDATION mode '{validation}'. Allowed values: {TopologyModel.ValidationNone}, {TopologyModel.ValidationEmpty}, {TopologyModel.ValidationWellFormedXml}."),
        };
    }

    private static string ValidateContractSentBy(string sentBy)
    {
        if (string.IsNullOrWhiteSpace(sentBy))
        {
            throw new ServiceBrokerConfigurationException("Contract binding SENT BY clause cannot be empty.");
        }

        string normalized = sentBy.Trim().ToUpperInvariant();
        return normalized switch
        {
            TopologyModel.SentByInitiator or TopologyModel.SentByTarget or TopologyModel.SentByAny => normalized,
            _ => throw new ServiceBrokerConfigurationException(
                $"Unsupported Service Broker CONTRACT SENT BY role '{sentBy}'. Allowed values: {TopologyModel.SentByInitiator}, {TopologyModel.SentByTarget}, {TopologyModel.SentByAny}."),
        };
    }

    internal static string EscapeSqlStringLiteral(string value) =>
        value.Replace("'", "''", StringComparison.Ordinal);

    private sealed record SqlBatchStatement(string Sql, bool RequiresOwnBatch);
}
