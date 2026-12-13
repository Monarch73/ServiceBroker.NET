using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Health;

/// <summary>
/// ASP.NET Core readiness <see cref="IHealthCheck"/> for <c>ServiceBroker.Net.Service</c> probing
/// SQL connectivity, <c>is_broker_enabled</c>, queue <c>is_receive_enabled</c>, worker liveness,
/// <c>sys.transmission_queue</c> errors/backlog, and optional DLQ depth thresholds (<c>FR-042</c>, <c>NFR-011</c>).
/// </summary>
public sealed class ServiceBrokerHealthCheck : IHealthCheck
{
    private const string SqlTargetDataKey = "sqlTarget";
    private const string SchemaDataKey = "schema";
    private const string ServiceInstanceIdDataKey = "serviceInstanceId";
    private const string ConfiguredEndpointsDataKey = "configuredEndpoints";
    private const string ActiveGrpcStreamsDataKey = "activeGrpcStreams";
    private const string ActiveSqlWorkersDataKey = "activeSqlWorkers";
    private const string DisabledQueuesDataKey = "disabledQueues";
    private const string IsBrokerEnabledDataKey = "isBrokerEnabled";
    private const string TransmissionQueueCountDataKey = "transmissionQueueCount";
    private const string TransmissionQueueErrorCountDataKey = "transmissionQueueErrorCount";
    private const string TransmissionQueueCheckDataKey = "transmissionQueueCheck";
    private const string DeadLetterQueueDepthDataKey = "deadLetterQueueDepth";
    private const string ErrorTypeDataKey = "errorType";
    private const string SkippedInsufficientPermissionsValue = "skipped_insufficient_permissions";

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly EndpointReceiveCoordinator _receiveCoordinator;
    private readonly IHostApplicationLifetime _hostLifetime;
    private readonly ServiceBrokerHealthCheckOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerHealthCheck"/> class.
    /// </summary>
    public ServiceBrokerHealthCheck(
        ITopologyStateProvider topologyStateProvider,
        ISqlConnectionFactory connectionFactory,
        EndpointReceiveCoordinator receiveCoordinator,
        IHostApplicationLifetime hostLifetime,
        IOptions<ServiceBrokerHealthCheckOptions>? options = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(receiveCoordinator);
        ArgumentNullException.ThrowIfNull(hostLifetime);

        _topologyStateProvider = topologyStateProvider;
        _connectionFactory = connectionFactory;
        _receiveCoordinator = receiveCoordinator;
        _hostLifetime = hostLifetime;
        _options = options?.Value ?? new ServiceBrokerHealthCheckOptions();
    }

    /// <inheritdoc />
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        string target = _connectionFactory.DescribeTarget();
        TopologyModel model = _topologyStateProvider.CurrentModel;

        var data = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            [SqlTargetDataKey] = target,
            [SchemaDataKey] = model.SchemaName,
            [ServiceInstanceIdDataKey] = _topologyStateProvider.ServiceInstanceId,
            [ConfiguredEndpointsDataKey] = model.Endpoints.Count,
            [ActiveGrpcStreamsDataKey] = _receiveCoordinator.ActiveStreamCount,
            [ActiveSqlWorkersDataKey] = _receiveCoordinator.ActiveSqlWorkerCount,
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
            data[DisabledQueuesDataKey] = string.Join(", ", runtimeDisabled);
        }

        try
        {
            await using SqlConnection connection = await _connectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);

            // 3. Verify sys.databases.is_broker_enabled = 1 (FR-042)
            bool isBrokerEnabled = await SqlBrokerCatalogReader
                .QueryIsBrokerEnabledAsync(connection, cancellationToken)
                .ConfigureAwait(false);
            data[IsBrokerEnabledDataKey] = isBrokerEnabled;
            if (!isBrokerEnabled)
            {
                return HealthCheckResult.Unhealthy(
                    $"SQL Server Service Broker is disabled on '{target}' (is_broker_enabled = 0).",
                    data: data);
            }

            // 4. Verify all active Service Broker queues in schema have is_receive_enabled = 1 (FR-039, FR-042, IT-REL-05)
            Dictionary<string, bool> queueStatuses = await SqlBrokerCatalogReader
                .QuerySchemaQueueStatusesAsync(connection, model.SchemaName, cancellationToken)
                .ConfigureAwait(false);
            List<string> disabledSqlQueues = queueStatuses
                .Where(static kvp => !kvp.Value)
                .Select(static kvp => kvp.Key)
                .ToList();

            var unconfirmedRuntimeDisabled = new List<string>();
            foreach (string ep in runtimeDisabled)
            {
                string expectedQueue = TopologyModel.FormatEndpointQueueName(ep);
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
                data[DisabledQueuesDataKey] = disabledList;
                return HealthCheckResult.Unhealthy(
                    $"One or more Service Broker queues are disabled (is_receive_enabled = 0): {disabledList}.",
                    data: data);
            }

            data.Remove(DisabledQueuesDataKey);

            var degradedReasons = new List<string>();

            // 5. Probe sys.transmission_queue for error statuses or backlog thresholds (gracefully degraded if VIEW DATABASE STATE denied)
            if (_options.CheckTransmissionQueue)
            {
                (long TotalCount, long ErrorCount)? txStats = await SqlBrokerCatalogReader
                    .TryQueryTransmissionQueueStatsAsync(connection, cancellationToken)
                    .ConfigureAwait(false);
                if (txStats.HasValue)
                {
                    data[TransmissionQueueCountDataKey] = txStats.Value.TotalCount;
                    data[TransmissionQueueErrorCountDataKey] = txStats.Value.ErrorCount;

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
                    data[TransmissionQueueCheckDataKey] = SkippedInsufficientPermissionsValue;
                }
            }

            // 6. Optional aggregate DLQ depth threshold check
            if (_options.DegradedDeadLetterQueueThreshold is > 0)
            {
                long? dlqRows = await SqlBrokerCatalogReader
                    .TryQueryDeadLetterDepthAsync(connection, model.SchemaName, cancellationToken)
                    .ConfigureAwait(false);
                if (dlqRows.HasValue)
                {
                    data[DeadLetterQueueDepthDataKey] = dlqRows.Value;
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
            data[ErrorTypeDataKey] = ex.GetType().Name;
            return HealthCheckResult.Unhealthy(
                $"ServiceBroker.Net.Service failed SQL readiness probe on '{target}': {safeError}",
                data: data);
        }
    }
}
