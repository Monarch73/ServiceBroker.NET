using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Models;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Direct SQL Server inside-view DMV inspector, raw-byte seeder, and guarded fault injector for
/// <c>ServiceBroker.Net.TestBench</c> (<c>FR-050</c>, <c>FR-051</c>, <c>NFR-022</c>, <c>ADR-013</c>).
/// </summary>
public sealed class TestBenchSqlInspector
{
    private readonly TestBenchOptions _options;

    /// <summary>Initializes a new instance of the <see cref="TestBenchSqlInspector"/> class.</summary>
    public TestBenchSqlInspector(IOptions<TestBenchOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
    }

    /// <summary>
    /// Queries live SQL Server Service Broker DMVs and metadata tables directly (<c>FR-050</c>, <c>FR-051</c>).
    /// </summary>
    public async Task<SqlBrokerDiagnosticsDto> QueryDiagnosticsAsync(CancellationToken cancellationToken = default)
    {
        EnsureSqlConfigured();
        string schema = TestBenchSafetyGuard.ValidateSqlIdentifier(_options.SchemaName, nameof(_options.SchemaName));
        SqlConnectionStringBuilder csb;
        try
        {
            csb = new SqlConnectionStringBuilder(_options.SqlConnectionString);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or KeyNotFoundException)
        {
            throw new ServiceBrokerConfigurationException(SensitiveDataRedactor.ScrubSecrets(ex.Message));
        }

        string sqlTarget = $"{csb.DataSource}/{csb.InitialCatalog}";

        await using var conn = new SqlConnection(_options.SqlConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        string dbName = csb.InitialCatalog;
        bool isBrokerEnabled = false;
        Guid brokerGuid = Guid.Empty;
        await using (var dbCmd = new SqlCommand(
            "SELECT name, CAST(is_broker_enabled AS BIT), service_broker_guid FROM sys.databases WHERE database_id = DB_ID();",
            conn))
        await using (SqlDataReader r = await dbCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            if (await r.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                dbName = r.GetString(0);
                isBrokerEnabled = r.GetBoolean(1);
                brokerGuid = r.GetGuid(2);
            }
        }

        var queues = new List<SqlQueueDmvDto>();
        await using (var qCmd = new SqlCommand(
            """
            SELECT s.name, q.name, CAST(q.is_receive_enabled AS BIT), ISNULL(SUM(p.rows), 0)
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
            LEFT JOIN sys.internal_tables AS it ON it.parent_object_id = q.object_id
            LEFT JOIN sys.partitions AS p ON p.object_id = it.object_id AND p.index_id IN (0, 1)
            WHERE s.name = @schema AND q.is_ms_shipped = 0
            GROUP BY s.name, q.name, q.is_receive_enabled
            ORDER BY q.name ASC;
            """,
            conn))
        {
            qCmd.Parameters.Add(new SqlParameter("@schema", SqlDbType.NVarChar, 128) { Value = schema });
            await using SqlDataReader r = await qCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await r.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                queues.Add(new SqlQueueDmvDto(r.GetString(0), r.GetString(1), r.GetBoolean(2), r.GetInt64(3)));
            }
        }

        var convStates = new List<ConversationStateCountDto>();
        await using (var cCmd = new SqlCommand(
            "SELECT state, state_desc, COUNT_BIG(*) FROM sys.conversation_endpoints GROUP BY state, state_desc ORDER BY state ASC;",
            conn))
        await using (SqlDataReader r = await cCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await r.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                convStates.Add(new ConversationStateCountDto(r.GetString(0), r.GetString(1), r.GetInt64(2)));
            }
        }

        long txCount = 0;
        await using (var txCountCmd = new SqlCommand("SELECT COUNT_BIG(*) FROM sys.transmission_queue;", conn))
        {
            object? scalar = await txCountCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            txCount = scalar is null or DBNull ? 0L : Convert.ToInt64(scalar, System.Globalization.CultureInfo.InvariantCulture);
        }

        var txErrors = new List<TransmissionQueueErrorDto>();
        await using (var txErrCmd = new SqlCommand(
            """
            SELECT TOP (50) conversation_handle, to_service_name, message_type_name, enqueue_time, transmission_status
            FROM sys.transmission_queue
            WHERE transmission_status IS NOT NULL AND LEN(transmission_status) > 0
            ORDER BY enqueue_time DESC;
            """,
            conn))
        await using (SqlDataReader r = await txErrCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
        {
            while (await r.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                txErrors.Add(new TransmissionQueueErrorDto(
                    r.GetGuid(0),
                    r.GetString(1),
                    r.GetString(2),
                    new DateTimeOffset(DateTime.SpecifyKind(r.GetDateTime(3), DateTimeKind.Utc)),
                    SensitiveDataRedactor.ScrubSecrets(r.GetString(4))));
            }
        }

        long dialogPoolCount = await TryCountTableAsync(conn, schema, "DialogPool", cancellationToken).ConfigureAwait(false);
        long retryStateCount = await TryCountTableAsync(conn, schema, "DelayedRetryState", cancellationToken).ConfigureAwait(false);
        List<SubscriptionDto> subscriptions = await TryListSubscriptionsAsync(conn, schema, cancellationToken).ConfigureAwait(false);

        return new SqlBrokerDiagnosticsDto(
            SqlTarget: sqlTarget,
            DatabaseName: dbName,
            IsBrokerEnabled: isBrokerEnabled,
            ServiceBrokerGuid: brokerGuid,
            Queues: queues,
            ConversationStates: convStates,
            TransmissionQueueCount: txCount,
            TransmissionQueueErrors: txErrors,
            DialogPoolCount: dialogPoolCount,
            Subscriptions: subscriptions,
            DelayedRetryStateCount: retryStateCount);
    }

    /// <summary>
    /// Injects raw non-JSON bytes directly into an endpoint's native Service Broker service to verify
    /// <c>DeserializationFailed</c> DLQ routing end-to-end (<c>FR-050</c>).
    /// </summary>
    public async Task SeedCorruptRawBytesAsync(string endpointName, string? rawText, CancellationToken cancellationToken = default)
    {
        EnsureSqlConfigured();
        _ = TestBenchSafetyGuard.EnsureDestructiveAllowed("raw-corrupt", _options.SqlConnectionString, _options);
        string safeEndpoint = (endpointName ?? string.Empty).Trim().ToLowerInvariant();
        _ = TestBenchSafetyGuard.EndpointToQueueName(safeEndpoint);
        string targetService = $"//servicebroker.net/services/{safeEndpoint}";
        byte[] rawBytes = System.Text.Encoding.UTF8.GetBytes(rawText ?? string.Empty);

        await using var conn = new SqlConnection(_options.SqlConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);

        await using var cmd = new SqlCommand(
            """
            DECLARE @h UNIQUEIDENTIFIER;
            BEGIN DIALOG CONVERSATION @h
                FROM SERVICE [//servicebroker.net/services/broker/bus]
                TO SERVICE @targetService
                ON CONTRACT [//servicebroker.net/v1/contracts/messaging]
                WITH ENCRYPTION = OFF;
            SEND ON CONVERSATION @h
                MESSAGE TYPE [//servicebroker.net/v1/messages/envelope] (@body);
            END CONVERSATION @h;
            """,
            conn,
            tx);
        cmd.Parameters.Add(new SqlParameter("@targetService", SqlDbType.NVarChar, 256) { Value = targetService });
        cmd.Parameters.Add(new SqlParameter("@body", SqlDbType.VarBinary, -1) { Value = rawBytes });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a strictly guarded SQL Server fault-injection action after enforcing <c>NFR-022</c> test-database prefix validation.
    /// </summary>
    public async Task<FaultInjectionResponse> InjectGuardedFaultAsync(
        string action,
        FaultInjectionRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(action);
        string normalizedAction = action.Trim().ToLowerInvariant();
        string dbName = TestBenchSafetyGuard.EnsureDestructiveAllowed(normalizedAction, _options.SqlConnectionString, _options);
        if (normalizedAction is not ("disable-queue" or "enable-queue" or "kill-worker-spids" or "new-broker" or "break-dialog" or "reset-test-db"))
        {
            throw new ServiceBrokerConfigurationException(
                $"Unknown fault action '{action}'. Supported actions: disable-queue, enable-queue, kill-worker-spids, new-broker, break-dialog, reset-test-db.");
        }

        string schema = TestBenchSafetyGuard.ValidateSqlIdentifier(_options.SchemaName, nameof(_options.SchemaName));
        string escapedSchema = TestBenchSafetyGuard.EscapeBracket(schema);

        if (string.Equals(normalizedAction, "new-broker", StringComparison.Ordinal))
        {
            var masterCsb = new SqlConnectionStringBuilder(_options.SqlConnectionString)
            {
                InitialCatalog = "master",
            };
            using (var poolConn = new SqlConnection(_options.SqlConnectionString))
            {
                SqlConnection.ClearPool(poolConn);
            }

            string escapedDb = TestBenchSafetyGuard.EscapeBracket(dbName);
            await using var masterConn = new SqlConnection(masterCsb.ConnectionString);
            await masterConn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var cmd = new SqlCommand(
                $"ALTER DATABASE {escapedDb} SET NEW_BROKER WITH ROLLBACK IMMEDIATE;",
                masterConn);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return new FaultInjectionResponse(normalizedAction, dbName, 1, $"Executed SET NEW_BROKER on database '{dbName}'.");
        }

        await using var conn = new SqlConnection(_options.SqlConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        switch (normalizedAction)
        {
            case "disable-queue":
            case "enable-queue":
                {
                    string queueName = ResolveTargetQueueName(request);
                    string escapedQueue = TestBenchSafetyGuard.EscapeBracket(queueName);
                    string status = normalizedAction == "enable-queue" ? "ON" : "OFF";
                    await using var cmd = new SqlCommand($"ALTER QUEUE {escapedSchema}.{escapedQueue} WITH STATUS = {status};", conn);
                    await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    return new FaultInjectionResponse(normalizedAction, dbName, 1, $"Set {schema}.{queueName} STATUS = {status}.");
                }

            case "kill-worker-spids":
                {
                    var spids = new List<short>();
                    await using (var findCmd = new SqlCommand(
                        """
                    SELECT DISTINCT r.session_id
                    FROM sys.dm_exec_requests AS r
                    INNER JOIN sys.dm_exec_sessions AS s ON s.session_id = r.session_id
                    CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) AS t
                    WHERE r.database_id = DB_ID()
                      AND r.session_id <> @@SPID
                      AND s.is_user_process = 1
                      AND (t.text LIKE N'%WAITFOR%' OR t.text LIKE N'%RECEIVE%');
                    """,
                        conn))
                    await using (SqlDataReader r = await findCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
                    {
                        while (await r.ReadAsync(cancellationToken).ConfigureAwait(false))
                        {
                            spids.Add(r.GetInt16(0));
                        }
                    }

                    int killed = 0;
                    foreach (short spid in spids)
                    {
                        try
                        {
                            await using var killCmd = new SqlCommand($"KILL {spid};", conn);
                            await killCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                            killed++;
                        }
                        catch (SqlException)
                        {
                            // Session already exited cleanly.
                        }
                    }

                    return new FaultInjectionResponse(normalizedAction, dbName, killed, $"Terminated {killed} active SQL receive worker SPID(s).");
                }

            case "break-dialog":
                {
                    string poolTable = $"{escapedSchema}.{TestBenchSafetyGuard.EscapeBracket("DialogPool")}";
                    Guid? handle = null;
                    await using (var findCmd = new SqlCommand($"SELECT TOP (1) [ConversationHandle] FROM {poolTable};", conn))
                    {
                        object? val = await findCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                        if (val is Guid g)
                        {
                            handle = g;
                        }
                    }

                    if (!handle.HasValue)
                    {
                        return new FaultInjectionResponse(normalizedAction, dbName, 0, "No pooled dialogs found to break.");
                    }

                    await using (var errCmd = new SqlCommand(
                        "END CONVERSATION @h WITH ERROR = 9001 DESCRIPTION = N'TestBench simulated dialog failure';",
                        conn))
                    {
                        errCmd.Parameters.Add(new SqlParameter("@h", SqlDbType.UniqueIdentifier) { Value = handle.Value });
                        await errCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    }

                    return new FaultInjectionResponse(normalizedAction, dbName, 1, $"Ended pooled dialog '{handle.Value:D}' with error 9001.");
                }

            case "reset-test-db":
                {
                    int cleared = 0;
                    foreach (string tbl in new[] { "Subscriptions", "DialogPool", "DelayedRetryState" })
                    {
                        try
                        {
                            await using var delCmd = new SqlCommand($"DELETE FROM {escapedSchema}.{TestBenchSafetyGuard.EscapeBracket(tbl)};", conn);
                            cleared += await delCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                        }
                        catch (SqlException ex) when (ex.Number == 208)
                        {
                            // Table does not exist yet.
                        }
                    }

                    return new FaultInjectionResponse(normalizedAction, dbName, cleared, $"Reset TestBench metadata tables ({cleared} row(s) removed).");
                }

            default:
                throw new ServiceBrokerConfigurationException(
                    $"Unknown fault action '{action}'. Supported actions: disable-queue, enable-queue, kill-worker-spids, new-broker, break-dialog, reset-test-db.");
        }
    }

    private static string ResolveTargetQueueName(FaultInjectionRequest? request)
    {
        if (request is null)
        {
            throw new ServiceBrokerConfigurationException("Queue fault action requires either endpointName or queueName.");
        }

        if (!string.IsNullOrWhiteSpace(request.QueueName))
        {
            return TestBenchSafetyGuard.ValidateSqlIdentifier(request.QueueName.Trim(), nameof(request.QueueName));
        }

        if (!string.IsNullOrWhiteSpace(request.EndpointName))
        {
            return TestBenchSafetyGuard.EndpointToQueueName(request.EndpointName.Trim().ToLowerInvariant());
        }

        throw new ServiceBrokerConfigurationException("Queue fault action requires either endpointName or queueName.");
    }

    private void EnsureSqlConfigured()
    {
        if (string.IsNullOrWhiteSpace(_options.SqlConnectionString))
        {
            throw new ServiceBrokerConfigurationException("TestBench:SqlConnectionString is not configured.");
        }
    }

    private static async Task<long> TryCountTableAsync(SqlConnection conn, string schema, string table, CancellationToken ct)
    {
        try
        {
            string fq = $"{TestBenchSafetyGuard.EscapeBracket(schema)}.{TestBenchSafetyGuard.EscapeBracket(table)}";
            await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM {fq};", conn);
            object? val = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return val is null or DBNull ? 0L : Convert.ToInt64(val, System.Globalization.CultureInfo.InvariantCulture);
        }
        catch (SqlException ex) when (ex.Number == 208)
        {
            return 0L;
        }
    }

    private static async Task<List<SubscriptionDto>> TryListSubscriptionsAsync(SqlConnection conn, string schema, CancellationToken ct)
    {
        var list = new List<SubscriptionDto>();
        try
        {
            string fq = $"{TestBenchSafetyGuard.EscapeBracket(schema)}.{TestBenchSafetyGuard.EscapeBracket("Subscriptions")}";
            await using var cmd = new SqlCommand(
                $"SELECT [MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc] FROM {fq} ORDER BY [MessageType], [EndpointName];",
                conn);
            await using SqlDataReader r = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await r.ReadAsync(ct).ConfigureAwait(false))
            {
                list.Add(new SubscriptionDto(
                    r.GetString(0),
                    r.GetString(1),
                    r.GetString(2),
                    new DateTimeOffset(DateTime.SpecifyKind(r.GetDateTime(3), DateTimeKind.Utc)),
                    new DateTimeOffset(DateTime.SpecifyKind(r.GetDateTime(4), DateTimeKind.Utc))));
            }
        }
        catch (SqlException ex) when (ex.Number == 208)
        {
            // Table not provisioned yet.
        }

        return list;
    }
}
