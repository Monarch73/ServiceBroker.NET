using System.Data;
using System.Data.SqlTypes;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Native Microsoft SQL Server Service Broker implementation of <see cref="IServiceBrokerTransport"/>
/// (<c>ADR-001</c>, <c>ADR-003</c>, <c>NFR-010</c>).
/// </summary>
public sealed class SqlServiceBrokerTransport : IServiceBrokerTransport
{
    /// <summary>
    /// SQL Server Service Broker instance specifier restricting dialog routing strictly to the current database.
    /// </summary>
    internal const string CurrentDatabaseBrokerInstance = "CURRENT DATABASE";

    /// <summary>
    /// Maximum hard upper bound for <c>RECEIVE TOP (@BatchSize)</c> per <c>SPEC-09</c> Section 2.2.
    /// </summary>
    public const int MaxReceiveBatchSize = ServiceBrokerServiceDefaults.MaxReceiveBatchSize;

    private const int BeginDialogSqlInitialCapacity = 256;
    private const int MinReceiveCommandTimeoutSeconds = 30;
    private const int ReceiveCommandTimeoutGraceSeconds = 30;
    private const int InitialReceiveListCapacityCap = 16;
    private const int MillisecondsPerSecond = 1_000;
    private const int MaxEndConversationErrorDescriptionLength = 3_000;
    private const int UnrolledLockThreshold = 16;
    private const string BeginConversationTimerSql = "BEGIN CONVERSATION TIMER (@Handle) TIMEOUT = @TimeoutSeconds;";
    private const string LockConversationsCursorSql = """
        DECLARE @h UNIQUEIDENTIFIER, @g UNIQUEIDENTIFIER;
        DECLARE sb_lock_cursor CURSOR LOCAL FAST_FORWARD FOR
            SELECT ce.[conversation_handle], ce.[conversation_group_id]
            FROM OPENJSON(@HandlesJson) AS j
            INNER JOIN sys.conversation_endpoints AS ce WITH (NOLOCK)
                ON ce.[conversation_handle] = TRY_CAST(j.[value] AS UNIQUEIDENTIFIER)
            WHERE ce.[state] IN ('SO', 'CO')
            ORDER BY CAST(j.[key] AS INT);
        OPEN sb_lock_cursor;
        FETCH NEXT FROM sb_lock_cursor INTO @h, @g;
        WHILE @@FETCH_STATUS = 0
        BEGIN
            BEGIN TRY
                MOVE CONVERSATION @h TO @g;
            END TRY
            BEGIN CATCH
                IF ERROR_NUMBER() NOT IN (8426, 8429, 8462) OR XACT_STATE() = -1
                    THROW;
            END CATCH;
            FETCH NEXT FROM sb_lock_cursor INTO @h, @g;
        END
        CLOSE sb_lock_cursor;
        DEALLOCATE sb_lock_cursor;
        """;

    /// <inheritdoc />
    public async Task<Guid> BeginDialogAsync(
        IBrokerTransactionContext transaction,
        string fromServiceUri,
        string toServiceUri,
        string contractUri,
        bool enableEncryption = false,
        int? lifetimeSeconds = null,
        string? brokerInstanceSpecifier = null,
        Guid? relatedConversationGroupId = null,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlContext = UnwrapContext(transaction);
        string validFromService = SqlIdentifierValidator.ValidateServiceBrokerUri(fromServiceUri);
        string validToService = SqlIdentifierValidator.ValidateServiceBrokerUri(toServiceUri);
        string validContract = SqlIdentifierValidator.ValidateServiceBrokerUri(contractUri);

        if (lifetimeSeconds is <= 0)
        {
            throw new ServiceBrokerConfigurationException("Dialog lifetimeSeconds must be a positive integer.");
        }

        string escapedFrom = SqlIdentifierValidator.EscapeBracketIdentifier(validFromService);
        string escapedContract = SqlIdentifierValidator.EscapeBracketIdentifier(validContract);

        bool isLocalCurrentDatabase = string.Equals(
            brokerInstanceSpecifier,
            CurrentDatabaseBrokerInstance,
            StringComparison.OrdinalIgnoreCase);

        var sql = new StringBuilder(BeginDialogSqlInitialCapacity);
        if (isLocalCurrentDatabase)
        {
            sql.AppendLine("IF NOT EXISTS (SELECT 1 FROM sys.services WHERE [name] = @ToService)");
            sql.AppendLine("   AND ISNULL(HAS_PERMS_BY_NAME(N'[' + REPLACE(@ToService, N']', N']]') + N']', N'SERVICE', N'SEND'), 0) = 0");
            sql.AppendLine("BEGIN");
            sql.AppendLine("    SELECT CAST(NULL AS UNIQUEIDENTIFIER);");
            sql.AppendLine("    RETURN;");
            sql.AppendLine("END;");
        }

        sql.AppendLine("DECLARE @Handle UNIQUEIDENTIFIER;");
        sql.AppendLine("BEGIN DIALOG CONVERSATION @Handle");
        sql.AppendLine(CultureInfo.InvariantCulture, $"    FROM SERVICE {escapedFrom}");

        if (!string.IsNullOrWhiteSpace(brokerInstanceSpecifier))
        {
            sql.AppendLine("    TO SERVICE @ToService, @BrokerInstance");
        }
        else
        {
            sql.AppendLine("    TO SERVICE @ToService");
        }

        sql.AppendLine(CultureInfo.InvariantCulture, $"    ON CONTRACT {escapedContract}");
        sql.Append(CultureInfo.InvariantCulture, $"    WITH ENCRYPTION = {(enableEncryption ? "ON" : "OFF")}");

        if (lifetimeSeconds.HasValue)
        {
            sql.Append(", LIFETIME = @LifetimeSeconds");
        }

        if (relatedConversationGroupId.HasValue)
        {
            sql.Append(", RELATED_CONVERSATION_GROUP = @RelatedGroup");
        }

        sql.AppendLine(";");
        sql.AppendLine("SELECT @Handle;");

        await using var command = new SqlCommand(sql.ToString(), sqlContext.Connection, sqlContext.Transaction);
        command.Parameters.Add("@ToService", SqlDbType.NVarChar, 256).Value = validToService;

        if (!string.IsNullOrWhiteSpace(brokerInstanceSpecifier))
        {
            command.Parameters.Add("@BrokerInstance", SqlDbType.NVarChar, 128).Value = brokerInstanceSpecifier;
        }

        if (lifetimeSeconds.HasValue)
        {
            command.Parameters.Add("@LifetimeSeconds", SqlDbType.Int).Value = lifetimeSeconds.Value;
        }

        if (relatedConversationGroupId.HasValue)
        {
            command.Parameters.Add("@RelatedGroup", SqlDbType.UniqueIdentifier).Value = relatedConversationGroupId.Value;
        }

        object? scalar = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        if (scalar is Guid handle)
        {
            return handle;
        }

        if (isLocalCurrentDatabase && (scalar is null || scalar is DBNull))
        {
            throw new EndpointNotFoundException(ExtractEndpointDisplayName(validToService), validToService);
        }

        throw new ServiceBrokerConfigurationException("BEGIN DIALOG CONVERSATION did not return a valid conversation handle.");
    }

    private const string ServicesPathSegment = "/services/";
    private static string ExtractEndpointDisplayName(string serviceUri)
    {
        int servicesMarker = serviceUri.LastIndexOf(ServicesPathSegment, StringComparison.OrdinalIgnoreCase);
        if (servicesMarker >= 0)
        {
            string candidate = serviceUri[(servicesMarker + ServicesPathSegment.Length)..];
            if (!string.IsNullOrWhiteSpace(candidate))
            {
                return candidate;
            }
        }

        return serviceUri;
    }

    /// <inheritdoc />
    public async Task SendAsync(
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlContext = UnwrapContext(transaction);
        string validMessageType = SqlIdentifierValidator.ValidateServiceBrokerUri(messageTypeUri);
        string escapedMessageType = SqlIdentifierValidator.EscapeBracketIdentifier(validMessageType);

        string sql = $"SEND ON CONVERSATION (@Handle) MESSAGE TYPE {escapedMessageType} (@Body);";
        await using var command = new SqlCommand(sql, sqlContext.Connection, sqlContext.Transaction);
        command.Parameters.Add("@Handle", SqlDbType.UniqueIdentifier).Value = conversationHandle;
        command.Parameters.Add("@Body", SqlDbType.VarBinary, -1).Value = messageBody.ToArray();

        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task SendMulticastAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<Guid> conversationHandles,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlContext = UnwrapContext(transaction);
        ArgumentNullException.ThrowIfNull(conversationHandles);

        if (conversationHandles.Count == 0)
        {
            return;
        }

        if (conversationHandles.Count == 1)
        {
            await SendAsync(transaction, conversationHandles[0], messageTypeUri, messageBody, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        string validMessageType = SqlIdentifierValidator.ValidateServiceBrokerUri(messageTypeUri);
        string escapedMessageType = SqlIdentifierValidator.EscapeBracketIdentifier(validMessageType);

        var handleParams = new string[conversationHandles.Count];
        for (int i = 0; i < conversationHandles.Count; i++)
        {
            handleParams[i] = string.Create(CultureInfo.InvariantCulture, $"@h{i}");
        }

        string sql = $"SEND ON CONVERSATION ({string.Join(", ", handleParams)}) MESSAGE TYPE {escapedMessageType} (@Body);";
        await using var command = new SqlCommand(sql, sqlContext.Connection, sqlContext.Transaction);
        for (int i = 0; i < conversationHandles.Count; i++)
        {
            command.Parameters.Add(handleParams[i], SqlDbType.UniqueIdentifier).Value = conversationHandles[i];
        }

        command.Parameters.Add("@Body", SqlDbType.VarBinary, -1).Value = messageBody.ToArray();
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task LockConversationsAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<Guid> conversationHandles,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlContext = UnwrapContext(transaction);
        ArgumentNullException.ThrowIfNull(conversationHandles);

        Guid[] sortedHandles = SortHandlesForSqlLocking(conversationHandles);
        if (sortedHandles.Length == 0)
        {
            return;
        }

        if (sortedHandles.Length <= UnrolledLockThreshold)
        {
            var sql = new StringBuilder(capacity: 40 + (sortedHandles.Length * 260));
            sql.AppendLine("DECLARE @g UNIQUEIDENTIFIER;");
            for (int i = 0; i < sortedHandles.Length; i++)
            {
                sql.AppendLine(
                    CultureInfo.InvariantCulture,
                    $"SET @g = NULL; SELECT @g = [conversation_group_id] FROM sys.conversation_endpoints WITH (NOLOCK) WHERE [conversation_handle] = @h{i} AND [state] IN ('SO', 'CO'); IF @g IS NOT NULL BEGIN TRY MOVE CONVERSATION @h{i} TO @g; END TRY BEGIN CATCH IF ERROR_NUMBER() NOT IN (8426, 8429, 8462) OR XACT_STATE() = -1 THROW; END CATCH;");
            }

            await using var command = new SqlCommand(sql.ToString(), sqlContext.Connection, sqlContext.Transaction);
            for (int i = 0; i < sortedHandles.Length; i++)
            {
                command.Parameters.Add(string.Create(CultureInfo.InvariantCulture, $"@h{i}"), SqlDbType.UniqueIdentifier).Value =
                    sortedHandles[i];
            }

            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        // Fixed-plan OPENJSON cursor path avoids recompiling large ad-hoc batches and removes any SQL parameter limit.
        string handlesJson = JsonSerializer.Serialize(sortedHandles);
        await using var cursorCommand = new SqlCommand(LockConversationsCursorSql, sqlContext.Connection, sqlContext.Transaction);
        cursorCommand.Parameters.Add("@HandlesJson", SqlDbType.NVarChar, -1).Value = handlesJson;
        await cursorCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Deduplicates non-empty conversation handles and sorts them ascending using SQL Server's
    /// <c>UNIQUEIDENTIFIER</c> comparison semantics (<see cref="SqlGuid"/>).
    /// </summary>
    internal static Guid[] SortHandlesForSqlLocking(IReadOnlyList<Guid> conversationHandles)
    {
        ArgumentNullException.ThrowIfNull(conversationHandles);

        if (conversationHandles.Count == 0)
        {
            return [];
        }

        var unique = new HashSet<Guid>(conversationHandles.Count);
        for (int i = 0; i < conversationHandles.Count; i++)
        {
            Guid handle = conversationHandles[i];
            if (handle != Guid.Empty)
            {
                unique.Add(handle);
            }
        }

        if (unique.Count == 0)
        {
            return [];
        }

        Guid[] sorted = [.. unique];
        if (sorted.Length > 1)
        {
            Array.Sort(sorted, static (left, right) => new SqlGuid(left).CompareTo(new SqlGuid(right)));
        }

        return sorted;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string queueName,
        int batchSize,
        int waitTimeoutMs,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlContext = UnwrapContext(transaction);
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(batchSize, MaxReceiveBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegative(waitTimeoutMs);

        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);

        string sql = $"""
            WAITFOR (
                RECEIVE TOP (@BatchSize)
                    [conversation_group_id],
                    [conversation_handle],
                    [message_sequence_number],
                    [message_type_name],
                    [message_body],
                    [service_name],
                    [service_contract_name],
                    [queuing_order]
                FROM {qualifiedQueue}
            ), TIMEOUT @WaitTimeoutMs;
            """;

        await using var command = new SqlCommand(sql, sqlContext.Connection, sqlContext.Transaction)
        {
            // Strictly greater than WAITFOR timeout per SPEC-09 Section 4
            CommandTimeout = Math.Max(MinReceiveCommandTimeoutSeconds, (waitTimeoutMs / MillisecondsPerSecond) + ReceiveCommandTimeoutGraceSeconds),
        };
        command.Parameters.Add("@BatchSize", SqlDbType.Int).Value = batchSize;
        command.Parameters.Add("@WaitTimeoutMs", SqlDbType.Int).Value = waitTimeoutMs;

        var messages = new List<ReceivedBrokerMessage>(Math.Min(batchSize, InitialReceiveListCapacityCap));
        await using SqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            ReadOnlyMemory<byte> body = await reader.IsDBNullAsync(4, cancellationToken).ConfigureAwait(false)
                ? ReadOnlyMemory<byte>.Empty
                : reader.GetFieldValue<byte[]>(4);

            messages.Add(new ReceivedBrokerMessage(
                ConversationGroupId: reader.GetGuid(0),
                ConversationHandle: reader.GetGuid(1),
                MessageSequenceNumber: reader.GetInt64(2),
                MessageTypeName: reader.GetString(3),
                MessageBody: body,
                ServiceName: reader.GetString(5),
                ContractName: reader.GetString(6),
                QueuingOrder: reader.GetInt64(7)));
        }

        return messages;
    }

    /// <inheritdoc />
    public async Task EndConversationAsync(
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        int? errorCode = null,
        string? errorDescription = null,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlContext = UnwrapContext(transaction);

        string sql = errorCode.HasValue
            ? "END CONVERSATION @Handle WITH ERROR = @ErrorCode DESCRIPTION = @ErrorDescription;"
            : "END CONVERSATION @Handle;";

        await using var command = new SqlCommand(sql, sqlContext.Connection, sqlContext.Transaction);
        command.Parameters.Add("@Handle", SqlDbType.UniqueIdentifier).Value = conversationHandle;

        if (errorCode.HasValue)
        {
            command.Parameters.Add("@ErrorCode", SqlDbType.Int).Value = errorCode.Value;
            command.Parameters.Add("@ErrorDescription", SqlDbType.NVarChar, MaxEndConversationErrorDescriptionLength).Value =
                string.IsNullOrWhiteSpace(errorDescription) ? "Service Broker conversation error." : errorDescription;
        }

        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task BeginConversationTimerAsync(
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        int timeoutSeconds,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlContext = UnwrapContext(transaction);
        ArgumentOutOfRangeException.ThrowIfLessThan(timeoutSeconds, 1);

        await using var command = new SqlCommand(BeginConversationTimerSql, sqlContext.Connection, sqlContext.Transaction);
        command.Parameters.Add("@Handle", SqlDbType.UniqueIdentifier).Value = conversationHandle;
        command.Parameters.Add("@TimeoutSeconds", SqlDbType.Int).Value = timeoutSeconds;

        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static SqlBrokerTransactionContext UnwrapContext(IBrokerTransactionContext transaction) =>
        SqlBrokerTransactionContext.Unwrap(transaction);
}
