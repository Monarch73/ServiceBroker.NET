using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Shared SQL Server catalog and DMV reader consolidating broker readiness, queue status/depth,
/// conversation state, and transmission queue queries across health checks and management diagnostics.
/// </summary>
internal static class SqlBrokerCatalogReader
{
    private const int SchemaNameMaxLength = 128;

    private const string IsBrokerEnabledSql =
        "SELECT CAST(is_broker_enabled AS BIT) FROM sys.databases WHERE database_id = DB_ID();";

    private const string SchemaQueueStatusesSql = """
        SELECT q.name, CAST(q.is_receive_enabled AS BIT)
        FROM sys.service_queues AS q
        INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
        WHERE s.name = @schemaName
          AND q.is_ms_shipped = 0;
        """;

    private const string QueueStatsWithPartitionsSql = """
        SELECT
            q.name,
            CAST(q.is_receive_enabled AS BIT) AS IsReceiveEnabled,
            ISNULL(SUM(p.rows), 0) AS QueueRowCount
        FROM sys.service_queues AS q
        INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
        LEFT JOIN sys.internal_tables AS it ON it.parent_object_id = q.object_id
        LEFT JOIN sys.partitions AS p ON p.object_id = it.object_id AND p.index_id IN (0, 1)
        WHERE s.name = @schemaName
          AND q.is_ms_shipped = 0
        GROUP BY q.name, q.is_receive_enabled;
        """;

    private const string QueueServiceUrisSql = """
        SELECT q.name, svc.name
        FROM sys.service_queues AS q
        INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
        INNER JOIN sys.services AS svc ON svc.service_queue_id = q.object_id
        WHERE s.name = @schemaName
          AND q.is_ms_shipped = 0;
        """;

    private const string TransmissionQueueStatsSql = """
        SELECT
            COUNT_BIG(*) AS TotalCount,
            ISNULL(SUM(CASE WHEN transmission_status IS NOT NULL AND LEN(transmission_status) > 0 THEN CAST(1 AS BIGINT) ELSE CAST(0 AS BIGINT) END), 0) AS ErrorCount
        FROM sys.transmission_queue;
        """;

    private const string DeadLetterDepthSql = """
        SELECT ISNULL(SUM(p.rows), 0)
        FROM sys.service_queues AS q
        INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
        INNER JOIN sys.internal_tables AS it ON it.parent_object_id = q.object_id
        INNER JOIN sys.partitions AS p ON p.object_id = it.object_id AND p.index_id IN (0, 1)
        WHERE s.name = @schemaName
          AND q.is_ms_shipped = 0
          AND q.name LIKE @deadLetterQueuePattern ESCAPE N'\';
        """;

    private const string ConversationStatesSql = """
        SELECT state, state_desc, COUNT_BIG(*) AS Cnt
        FROM sys.conversation_endpoints
        GROUP BY state, state_desc
        ORDER BY state ASC;
        """;

    private const string TransmissionQueueErrorsSql = """
        SELECT TOP (@maxCount)
            conversation_handle,
            to_service_name,
            message_type_name,
            enqueue_time,
            transmission_status
        FROM sys.transmission_queue
        WHERE transmission_status IS NOT NULL
          AND LEN(transmission_status) > 0
        ORDER BY enqueue_time DESC;
        """;

    private static readonly string DeadLetterQueueLikePattern =
        $"%{EscapeSqlLikeLiteral(TopologyModel.DeadLetterQueueSuffix)}";

    public static async Task<bool> QueryIsBrokerEnabledAsync(
        SqlConnection connection,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var cmd = new SqlCommand(IsBrokerEnabledSql, connection);
        object? result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is bool enabled && enabled;
    }

    /// <summary>
    /// Queries <c>sys.service_queues</c> without joining <c>sys.partitions</c> or catching errors so
    /// least-privilege logins without <c>VIEW DEFINITION</c> return 0 rows cleanly.
    /// </summary>
    public static async Task<Dictionary<string, bool>> QuerySchemaQueueStatusesAsync(
        SqlConnection connection,
        string schemaName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);

        var statuses = new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase);
        await using var cmd = new SqlCommand(SchemaQueueStatusesSql, connection);
        cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, SchemaNameMaxLength) { Value = schemaName });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            statuses[reader.GetString(0)] = reader.GetBoolean(1);
        }

        return statuses;
    }

    public static async Task<Dictionary<string, (bool IsReceiveEnabled, long RowCount)>> QueryQueueStatsAsync(
        SqlConnection connection,
        string schemaName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);

        var result = new Dictionary<string, (bool, long)>(StringComparer.OrdinalIgnoreCase);
        try
        {
            await using var cmd = new SqlCommand(QueueStatsWithPartitionsSql, connection);
            cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, SchemaNameMaxLength) { Value = schemaName });

            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                result[reader.GetString(0)] = (reader.GetBoolean(1), reader.GetInt64(2));
            }
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            // Fallback without partition row counts if VIEW DATABASE STATE is denied
            Dictionary<string, bool> statuses = await QuerySchemaQueueStatusesAsync(
                connection,
                schemaName,
                cancellationToken).ConfigureAwait(false);
            foreach (KeyValuePair<string, bool> kvp in statuses)
            {
                result[kvp.Key] = (kvp.Value, 0L);
            }
        }

        return result;
    }

    public static async Task<Dictionary<string, string>> QueryQueueServiceUrisAsync(
        SqlConnection connection,
        string schemaName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);

        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await using var cmd = new SqlCommand(QueueServiceUrisSql, connection);
        cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, SchemaNameMaxLength) { Value = schemaName });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            string queueName = reader.GetString(0);
            string serviceName = reader.GetString(1);
            if (!serviceName.EndsWith(TopologyModel.DeadLetterServiceSuffix, StringComparison.OrdinalIgnoreCase)
                || !result.ContainsKey(queueName))
            {
                result[queueName] = serviceName;
            }
        }

        return result;
    }

    public static async Task<(long TotalCount, long ErrorCount)?> TryQueryTransmissionQueueStatsAsync(
        SqlConnection connection,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        try
        {
            await using var cmd = new SqlCommand(TransmissionQueueStatsSql, connection);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                return (reader.GetInt64(0), reader.GetInt64(1));
            }

            return (0, 0);
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            // VIEW DATABASE STATE denied under strict least-privilege runtime role (SPEC-10 §2.2)
            return null;
        }
    }

    public static async Task<long?> TryQueryDeadLetterDepthAsync(
        SqlConnection connection,
        string schemaName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);

        try
        {
            await using var cmd = new SqlCommand(DeadLetterDepthSql, connection);
            cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, SchemaNameMaxLength) { Value = schemaName });
            cmd.Parameters.Add(new SqlParameter("@deadLetterQueuePattern", SqlDbType.NVarChar, SchemaNameMaxLength) { Value = DeadLetterQueueLikePattern });
            object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return scalar is null or DBNull
                ? 0L
                : Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            return null;
        }
    }

    public static async Task<List<ConversationStateCountDto>> TryQueryConversationStatesAsync(
        SqlConnection connection,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var states = new List<ConversationStateCountDto>();
        try
        {
            await using var cmd = new SqlCommand(ConversationStatesSql, connection);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                states.Add(new ConversationStateCountDto(reader.GetString(0), reader.GetString(1), reader.GetInt64(2)));
            }
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            // Gracefully degrade if VIEW DATABASE STATE is denied (SPEC-10 §2.2)
        }

        return states;
    }

    public static async Task<List<TransmissionQueueErrorDto>> TryQueryTransmissionQueueErrorsAsync(
        SqlConnection connection,
        int maxCount,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        int effectiveMax = Math.Max(1, maxCount);
        var errors = new List<TransmissionQueueErrorDto>();
        try
        {
            await using var cmd = new SqlCommand(TransmissionQueueErrorsSql, connection);
            cmd.Parameters.Add(new SqlParameter("@maxCount", SqlDbType.Int) { Value = effectiveMax });

            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                errors.Add(new TransmissionQueueErrorDto(
                    ConversationHandle: reader.GetGuid(0),
                    ToServiceName: reader.GetString(1),
                    MessageTypeName: reader.GetString(2),
                    EnqueueTimeUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)),
                    TransmissionStatus: SensitiveDataRedactor.ScrubSecrets(reader.GetString(4))));
            }
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            // Gracefully degrade if VIEW DATABASE STATE is denied
        }

        return errors;
    }

    private static string EscapeSqlLikeLiteral(string value) =>
        value
            .Replace(@"\", @"\\", StringComparison.Ordinal)
            .Replace("%", @"\%", StringComparison.Ordinal)
            .Replace("_", @"\_", StringComparison.Ordinal)
            .Replace("[", @"\[", StringComparison.Ordinal);
}
