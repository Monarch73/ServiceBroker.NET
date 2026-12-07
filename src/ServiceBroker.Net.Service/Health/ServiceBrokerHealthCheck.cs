using System.Data;
using System.Text.Json;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Health
{
    /// <summary>
    /// ASP.NET Core readiness <see cref="IHealthCheck"/> for <c>ServiceBroker.Net.Service</c> probing
    /// SQL connectivity, <c>is_broker_enabled</c>, queue <c>is_receive_enabled</c>, worker liveness,
    /// <c>sys.transmission_queue</c> errors/backlog, and optional DLQ depth thresholds (<c>FR-042</c>, <c>NFR-011</c>).
    /// </summary>
    public sealed class ServiceBrokerHealthCheck : IHealthCheck
    {
        private readonly BrokerEngine _engine;
        private readonly EndpointReceiveCoordinator _receiveCoordinator;
        private readonly IHostApplicationLifetime _hostLifetime;
        private readonly ServiceBrokerHealthCheckOptions _options;

        /// <summary>
        /// Initializes a new instance of the <see cref="ServiceBrokerHealthCheck"/> class.
        /// </summary>
        public ServiceBrokerHealthCheck(
            BrokerEngine engine,
            EndpointReceiveCoordinator receiveCoordinator,
            IHostApplicationLifetime hostLifetime,
            IOptions<ServiceBrokerHealthCheckOptions>? options = null)
        {
            ArgumentNullException.ThrowIfNull(engine);
            ArgumentNullException.ThrowIfNull(receiveCoordinator);
            ArgumentNullException.ThrowIfNull(hostLifetime);

            _engine = engine;
            _receiveCoordinator = receiveCoordinator;
            _hostLifetime = hostLifetime;
            _options = options?.Value ?? new ServiceBrokerHealthCheckOptions();
        }

        /// <inheritdoc />
        public async Task<HealthCheckResult> CheckHealthAsync(
            HealthCheckContext context,
            CancellationToken cancellationToken = default)
        {
            string target = _engine.ConnectionFactory.DescribeTarget();
            TopologyModel model = _engine.CurrentModel;

            var data = new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["sqlTarget"] = target,
                ["schema"] = model.SchemaName,
                ["serviceInstanceId"] = _engine.ServiceInstanceId,
                ["configuredEndpoints"] = model.Endpoints.Count,
                ["activeGrpcStreams"] = _receiveCoordinator.ActiveStreamCount,
                ["activeSqlWorkers"] = _receiveCoordinator.ActiveSqlWorkerCount,
            };

            // 1. Transition /health/ready to Unhealthy immediately on SIGTERM graceful shutdown (SPEC-03 §7.1)
            if (_hostLifetime.ApplicationStopping.IsCancellationRequested)
            {
                return HealthCheckResult.Unhealthy("ServiceBroker.Net.Service is shutting down.", data: data);
            }

            // 2. Check in-memory disabled-queue detections first (SQL error 9617)
            IReadOnlyList<string> runtimeDisabled = _receiveCoordinator.GetDisabledEndpoints();
            if (runtimeDisabled.Count > 0)
            {
                data["disabledQueues"] = string.Join(", ", runtimeDisabled);
            }

            try
            {
                await using SqlConnection connection = await _engine.ConnectionFactory
                    .CreateOpenConnectionAsync(cancellationToken)
                    .ConfigureAwait(false);

                // 3. Verify sys.databases.is_broker_enabled = 1 (FR-042)
                bool isBrokerEnabled = await QueryIsBrokerEnabledAsync(connection, cancellationToken).ConfigureAwait(false);
                data["isBrokerEnabled"] = isBrokerEnabled;
                if (!isBrokerEnabled)
                {
                    return HealthCheckResult.Unhealthy(
                        $"SQL Server Service Broker is disabled on '{target}' (is_broker_enabled = 0).",
                        data: data);
                }

                // 4. Verify all active Service Broker queues in schema have is_receive_enabled = 1 (FR-039, FR-042, IT-REL-05)
                Dictionary<string, bool> queueStatuses = await QuerySchemaQueueStatusesAsync(connection, model.SchemaName, cancellationToken)
                    .ConfigureAwait(false);
                List<string> disabledSqlQueues = queueStatuses
                    .Where(static kvp => !kvp.Value)
                    .Select(static kvp => kvp.Key)
                    .ToList();

                var unconfirmedRuntimeDisabled = new List<string>();
                foreach (string ep in runtimeDisabled)
                {
                    string expectedQueue = $"q_{SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(ep)}";
                    if (queueStatuses.TryGetValue(expectedQueue, out bool isReceiveEnabled) && isReceiveEnabled)
                    {
                        // Live SQL Server catalog confirms this queue is re-enabled; reconcile stale worker flag
                        _receiveCoordinator.ClearQueueDisabled(ep);
                    }
                    else
                    {
                        unconfirmedRuntimeDisabled.Add(ep);
                    }
                }

                if (disabledSqlQueues.Count > 0 || unconfirmedRuntimeDisabled.Count > 0)
                {
                    string disabledList = string.Join(
                        ", ",
                        disabledSqlQueues
                            .Concat(unconfirmedRuntimeDisabled)
                            .Distinct(StringComparer.OrdinalIgnoreCase)
                            .OrderBy(static s => s, StringComparer.OrdinalIgnoreCase));
                    data["disabledQueues"] = disabledList;
                    return HealthCheckResult.Unhealthy(
                        $"One or more Service Broker queues are disabled (is_receive_enabled = 0): {disabledList}.",
                        data: data);
                }

                data.Remove("disabledQueues");

                var degradedReasons = new List<string>();

                // 5. Probe sys.transmission_queue for error statuses or backlog thresholds (gracefully degraded if VIEW DATABASE STATE denied)
                if (_options.CheckTransmissionQueue)
                {
                    (long TotalCount, long ErrorCount)? txStats = await TryQueryTransmissionQueueAsync(connection, cancellationToken)
                        .ConfigureAwait(false);
                    if (txStats.HasValue)
                    {
                        data["transmissionQueueCount"] = txStats.Value.TotalCount;
                        data["transmissionQueueErrorCount"] = txStats.Value.ErrorCount;

                        if (txStats.Value.ErrorCount > 0)
                        {
                            degradedReasons.Add($"{txStats.Value.ErrorCount} message(s) in sys.transmission_queue have non-empty transmission_status errors");
                        }

                        if (_options.DegradedTransmissionQueueThreshold > 0
                            && txStats.Value.TotalCount >= _options.DegradedTransmissionQueueThreshold)
                        {
                            degradedReasons.Add($"sys.transmission_queue backlog ({txStats.Value.TotalCount}) reached threshold ({_options.DegradedTransmissionQueueThreshold})");
                        }
                    }
                    else
                    {
                        data["transmissionQueueCheck"] = "skipped_insufficient_permissions";
                    }
                }

                // 6. Optional aggregate DLQ depth threshold check
                if (_options.DegradedDeadLetterQueueThreshold is > 0)
                {
                    long? dlqRows = await TryQueryDeadLetterDepthAsync(connection, model, cancellationToken)
                        .ConfigureAwait(false);
                    if (dlqRows.HasValue)
                    {
                        data["deadLetterQueueDepth"] = dlqRows.Value;
                        if (dlqRows.Value >= _options.DegradedDeadLetterQueueThreshold.Value)
                        {
                            degradedReasons.Add($"Dead-letter queue depth ({dlqRows.Value}) reached threshold ({_options.DegradedDeadLetterQueueThreshold.Value})");
                        }
                    }
                }

                if (degradedReasons.Count > 0)
                {
                    return HealthCheckResult.Degraded(string.Join("; ", degradedReasons), data: data);
                }

                return HealthCheckResult.Healthy(
                    $"ServiceBroker.Net.Service is ready on '{target}' ({model.Endpoints.Count} endpoint(s)).",
                    data);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return HealthCheckResult.Unhealthy(
                    $"ServiceBroker.Net.Service readiness probe to '{target}' was cancelled or timed out.",
                    data: data);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Strictly scrub any secrets before placing exception message in health output (NFR-011)
                string safeError = SensitiveDataRedactor.ScrubSecrets(ex.Message);
                data["errorType"] = ex.GetType().Name;
                return HealthCheckResult.Unhealthy(
                    $"ServiceBroker.Net.Service failed SQL readiness probe on '{target}': {safeError}",
                    data: data);
            }
        }

        private static async Task<bool> QueryIsBrokerEnabledAsync(SqlConnection connection, CancellationToken cancellationToken)
        {
            await using var cmd = new SqlCommand(
                "SELECT CAST(is_broker_enabled AS BIT) FROM sys.databases WHERE database_id = DB_ID();",
                connection);
            object? result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return result is bool enabled && enabled;
        }

        private static async Task<Dictionary<string, bool>> QuerySchemaQueueStatusesAsync(
            SqlConnection connection,
            string schemaName,
            CancellationToken cancellationToken)
        {
            var statuses = new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase);
            await using var cmd = new SqlCommand(
                """
                SELECT q.name, CAST(q.is_receive_enabled AS BIT)
                FROM sys.service_queues AS q
                INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
                WHERE s.name = @schemaName
                  AND q.is_ms_shipped = 0;
                """,
                connection);
            cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, 128) { Value = schemaName });

            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                statuses[reader.GetString(0)] = reader.GetBoolean(1);
            }

            return statuses;
        }

        private static async Task<(long TotalCount, long ErrorCount)?> TryQueryTransmissionQueueAsync(
            SqlConnection connection,
            CancellationToken cancellationToken)
        {
            try
            {
                await using var cmd = new SqlCommand(
                    """
                    SELECT
                        COUNT_BIG(*) AS TotalCount,
                        ISNULL(SUM(CASE WHEN transmission_status IS NOT NULL AND LEN(transmission_status) > 0 THEN CAST(1 AS BIGINT) ELSE CAST(0 AS BIGINT) END), 0) AS ErrorCount
                    FROM sys.transmission_queue;
                    """,
                    connection);
                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    return (reader.GetInt64(0), reader.GetInt64(1));
                }

                return (0, 0);
            }
            catch (SqlException ex) when (ex.Number is 297 or 300 or 229)
            {
                // VIEW DATABASE STATE denied under strict least-privilege runtime role (SPEC-10 §2.2)
                return null;
            }
        }

        private static async Task<long?> TryQueryDeadLetterDepthAsync(
            SqlConnection connection,
            TopologyModel model,
            CancellationToken cancellationToken)
        {
            try
            {
                await using var cmd = new SqlCommand(
                    """
                    SELECT ISNULL(SUM(p.rows), 0)
                    FROM sys.service_queues AS q
                    INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
                    INNER JOIN sys.internal_tables AS it ON it.parent_object_id = q.object_id
                    INNER JOIN sys.partitions AS p ON p.object_id = it.object_id AND p.index_id IN (0, 1)
                    WHERE s.name = @schemaName
                      AND q.is_ms_shipped = 0
                      AND q.name LIKE N'%\_dlq' ESCAPE N'\';
                    """,
                    connection);
                cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, 128) { Value = model.SchemaName });
                object? scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                return scalar is null || scalar is DBNull ? 0L : Convert.ToInt64(scalar, System.Globalization.CultureInfo.InvariantCulture);
            }
            catch (SqlException ex) when (ex.Number is 297 or 300 or 229)
            {
                return null;
            }
        }
    }
}

namespace ServiceBroker.Net.Service
{
    /// <summary>
    /// Health check registration and ASP.NET Core endpoint mapping extensions for <c>ServiceBroker.Net.Service</c>
    /// (<c>FR-042</c>, <c>NFR-021</c>, <c>SPEC-06</c> Section 4.1).
    /// </summary>
    public static class ServiceBrokerHealthCheckExtensions
    {
        /// <summary>The default readiness health check tag used by <c>/health/ready</c>.</summary>
        public const string ReadyTag = "ready";

        private static readonly JsonSerializerOptions HealthJsonOptions = new()
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            WriteIndented = false,
        };

        /// <summary>
        /// Registers <see cref="ServiceBrokerHealthCheck"/> on the ASP.NET Core health check builder.
        /// </summary>
        public static IHealthChecksBuilder AddServiceBrokerHealthCheck(
            this IHealthChecksBuilder builder,
            Action<ServiceBrokerHealthCheckOptions>? configure = null,
            string name = "servicebroker-service",
            HealthStatus? failureStatus = null,
            IEnumerable<string>? tags = null,
            TimeSpan? timeout = null)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentException.ThrowIfNullOrWhiteSpace(name);

            if (configure is not null)
            {
                builder.Services.Configure(configure);
            }

            string[] effectiveTags = tags is null
                ? [ReadyTag]
                : [.. tags.Append(ReadyTag).Distinct(StringComparer.OrdinalIgnoreCase)];

            return builder.Add(new HealthCheckRegistration(
                name,
                static sp => new ServiceBrokerHealthCheck(
                    sp.GetRequiredService<BrokerEngine>(),
                    sp.GetRequiredService<EndpointReceiveCoordinator>(),
                    sp.GetRequiredService<IHostApplicationLifetime>(),
                    sp.GetService<IOptions<ServiceBrokerHealthCheckOptions>>()),
                failureStatus,
                effectiveTags,
                timeout));
        }

        /// <summary>
        /// Maps the standard <c>/health/live</c> (process liveness) and <c>/health/ready</c> (SQL &amp; queue readiness)
        /// HTTP endpoints (<c>FR-042</c>, <c>NFR-021</c>).
        /// </summary>
        public static IEndpointRouteBuilder MapServiceBrokerHealthChecks(this IEndpointRouteBuilder endpoints)
        {
            ArgumentNullException.ThrowIfNull(endpoints);

            endpoints.MapHealthChecks("/health/live", new HealthCheckOptions
            {
                Predicate = static _ => false,
                ResponseWriter = WriteHealthJsonResponseAsync,
            });

            endpoints.MapHealthChecks("/health/ready", new HealthCheckOptions
            {
                Predicate = static registration => registration.Tags.Contains(ReadyTag, StringComparer.OrdinalIgnoreCase),
                ResponseWriter = WriteHealthJsonResponseAsync,
            });

            return endpoints;
        }

        private static Task WriteHealthJsonResponseAsync(HttpContext httpContext, HealthReport report)
        {
            httpContext.Response.ContentType = "application/json; charset=utf-8";

            var payload = new
            {
                status = report.Status.ToString(),
                totalDurationMs = Math.Round(report.TotalDuration.TotalMilliseconds, 2),
                checks = report.Entries.ToDictionary(
                    static kvp => kvp.Key,
                    static kvp => new
                    {
                        status = kvp.Value.Status.ToString(),
                        description = SensitiveDataRedactor.ScrubSecrets(kvp.Value.Description),
                        durationMs = Math.Round(kvp.Value.Duration.TotalMilliseconds, 2),
                        data = kvp.Value.Data,
                    },
                    StringComparer.Ordinal),
            };

            return httpContext.Response.WriteAsync(
                JsonSerializer.Serialize(payload, HealthJsonOptions),
                httpContext.RequestAborted);
        }
    }
}
