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
    private const int ProvisioningScriptInitialCapacity = 4096;
    private const int GrantScriptInitialCapacity = 1024;
    private const string PoisonStatusOn = "ON";
    private const string PoisonStatusOff = "OFF";

    /// <summary>
    /// Generates a complete, idempotent T-SQL deployment script executable repeatedly against SQL Server with zero side effects.
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <param name="grantRoleName">Optional SQL database role or user name to receive least-privilege runtime grants.</param>
    /// <param name="includeDlqReceiveGrant">Whether to include <c>GRANT RECEIVE</c> on DLQ queues when <paramref name="grantRoleName"/> is specified.</param>
    /// <returns>A deterministic, credential-free T-SQL script.</returns>
    public static string GenerateProvisioningScript(
        ITopologyModel model,
        string? grantRoleName = null,
        bool includeDlqReceiveGrant = true)
    {
        ArgumentNullException.ThrowIfNull(model);

        var sb = new StringBuilder(ProvisioningScriptInitialCapacity);
        sb.AppendLine("-- =============================================================================");
        sb.AppendLine(CultureInfo.InvariantCulture, $"-- ServiceBroker.NET Idempotent Topology Provisioning Script (Schema v{TopologyModel.CurrentSchemaVersion})");
        sb.AppendLine("-- Safe to execute repeatedly; contains zero environment credentials.");
        sb.AppendLine("-- Prerequisite: ALTER DATABASE [<DatabaseName>] SET ENABLE_BROKER;");
        sb.AppendLine("-- =============================================================================");
        sb.AppendLine("SET NOCOUNT ON;");
        sb.AppendLine();

        IReadOnlyList<string> statements = GenerateProvisioningStatements(model);
        for (int i = 0; i < statements.Count; i++)
        {
            sb.AppendLine(statements[i]);
            if (i == 0)
            {
                // Separate CREATE SCHEMA into its own batch so subsequent statements resolve the schema cleanly.
                sb.AppendLine("GO");
            }

            sb.AppendLine();
        }

        sb.AppendLine("GO");
        sb.AppendLine();

        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(model.SchemaName);
        string versionsTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SchemaVersionsTableName);
        sb.AppendLine("-- Record Schema Version & current service_broker_guid");
        sb.AppendLine(string.Create(
            CultureInfo.InvariantCulture,
            $"IF NOT EXISTS (SELECT 1 FROM {versionsTable} WHERE [Version] = {TopologyModel.CurrentSchemaVersion})"));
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

        return sb.ToString();
    }

    /// <summary>
    /// Generates least-privilege runtime <c>GRANT</c> statements for a SQL database role or principal (<c>SPEC-10</c>, <c>NFR-009</c>).
    /// Grants zero DDL permissions.
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <param name="roleName">The SQL database role or user identifier.</param>
    /// <param name="includeDlqReceiveGrant">Whether to grant <c>RECEIVE</c> on DLQ queues for Management API replay/peek.</param>
    /// <returns>Deterministic T-SQL <c>GRANT</c> statements.</returns>
    public static string GenerateLeastPrivilegeGrantScript(
        ITopologyModel model,
        string roleName,
        bool includeDlqReceiveGrant = true)
    {
        ArgumentNullException.ThrowIfNull(model);
        string validRole = SqlIdentifierValidator.ValidateSqlObjectName(roleName);
        string escapedRole = SqlIdentifierValidator.EscapeBracketIdentifier(validRole);
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(model.SchemaName);

        var sb = new StringBuilder(GrantScriptInitialCapacity);
        sb.AppendLine(CultureInfo.InvariantCulture, $"-- Least-Privilege Runtime Grants for {escapedRole} (Zero DDL Permissions)");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.DialogPoolTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.SubscriptionsTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.DelayedRetryStateTableName)} TO {escapedRole};");
        sb.AppendLine(CultureInfo.InvariantCulture, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, TopologyModel.ScheduledMessagesTableName)} TO {escapedRole};");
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

        return sb.ToString();
    }

    /// <summary>
    /// Returns the ordered sequence of idempotent DDL statements shared by both
    /// <see cref="GenerateProvisioningScript"/> and <see cref="TopologyProvisioner"/> (<c>ADR-006</c>).
    /// </summary>
    /// <param name="model">The validated topology model.</param>
    /// <returns>An ordered list of idempotent T-SQL DDL statements.</returns>
    public static IReadOnlyList<string> GenerateProvisioningStatements(ITopologyModel model)
    {
        ArgumentNullException.ThrowIfNull(model);

        var statements = new List<string>();
        string schemaLiteral = EscapeSqlStringLiteral(model.SchemaName);
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(model.SchemaName);

        // 1. Schema (CREATE SCHEMA must run as its own batch via EXEC inside conditional block)
        statements.Add(
            $"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{schemaLiteral}')\n    EXEC(N'CREATE SCHEMA {EscapeSqlStringLiteral(escapedSchema)};');");

        // 2. Message Types (VALIDATION = NONE per ADR-002)
        foreach (ServiceBrokerMessageTypeDefinition messageType in model.MessageTypes)
        {
            string uriLiteral = EscapeSqlStringLiteral(messageType.Uri);
            string escapedUri = SqlIdentifierValidator.EscapeBracketIdentifier(messageType.Uri);
            string validation = ValidateMessageTypeValidation(messageType.Validation);
            statements.Add(
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_message_types WHERE name = N'{uriLiteral}')\n    CREATE MESSAGE TYPE {escapedUri} VALIDATION = {validation};");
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

            statements.Add(
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_contracts WHERE name = N'{uriLiteral}')\n    CREATE CONTRACT {escapedUri} (\n        {bindings}\n    );");
        }

        // 4. Five Permitted Non-Queue Operational Metadata Tables (ADR-001)
        statements.Add(BuildSchemaVersionsTableSql(model.SchemaName));
        statements.Add(BuildSubscriptionsTableSql(model.SchemaName));
        statements.Add(BuildDialogPoolTableSql(model.SchemaName));
        statements.Add(BuildDelayedRetryStateTableSql(model.SchemaName));
        statements.Add(BuildScheduledMessagesTableSql(model.SchemaName));

        // 5. Native Service Broker Queues (STATUS = ON, RETENTION = OFF, NO ACTIVATION per ADR-010)
        foreach (ServiceBrokerQueueDefinition queue in model.Queues)
        {
            string queueSchemaLiteral = EscapeSqlStringLiteral(queue.SchemaName);
            string queueNameLiteral = EscapeSqlStringLiteral(queue.QueueName);
            string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(queue.SchemaName, queue.QueueName);
            string poisonStatus = queue.EnableNativePoisonMessageHandling ? PoisonStatusOn : PoisonStatusOff;

            statements.Add(
                $"IF NOT EXISTS (SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = N'{queueSchemaLiteral}' AND q.name = N'{queueNameLiteral}')\n    CREATE QUEUE {qualifiedQueue} WITH STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = {poisonStatus});");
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

            statements.Add(
                $"IF NOT EXISTS (SELECT 1 FROM sys.services WHERE name = N'{serviceUriLiteral}')\n    CREATE SERVICE {escapedServiceUri} ON QUEUE {qualifiedQueue} ({contractList});");
        }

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

    private static string BuildSubscriptionsTableSql(string schemaName)
    {
        string schemaLiteral = EscapeSqlStringLiteral(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName);
        string pkName = SqlIdentifierValidator.EscapeBracketIdentifier($"PK_{schemaName}_{TopologyModel.SubscriptionsTableName}");

        return $"""
            IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schemaLiteral}' AND t.name = N'{TopologyModel.SubscriptionsTableName}')
            CREATE TABLE {tableName} (
                [MessageType]       NVARCHAR(256) NOT NULL,
                [SubscriberService] NVARCHAR(256) NOT NULL,
                [EndpointName]      NVARCHAR(128) NOT NULL,
                [RegisteredAtUtc]   DATETIME2(3)  NOT NULL,
                [LastSeenAtUtc]     DATETIME2(3)  NOT NULL,
                CONSTRAINT {pkName} PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService])
            );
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

    private static string EscapeSqlStringLiteral(string value) =>
        value.Replace("'", "''", StringComparison.Ordinal);
}
