using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Persistence;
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
    private readonly IBrokerCatalogStore _catalogStore;
    private readonly IReceiveEndpointDiagnostics _receiveDiagnostics;
    private readonly IHostApplicationLifetime _hostLifetime;
    private readonly ServiceBrokerHealthCheckOptions _options;
    private readonly IReplyEndpointHost? _replyEndpointHost;

    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerHealthCheck"/> class.
    /// </summary>
    public ServiceBrokerHealthCheck(
        ITopologyStateProvider topologyStateProvider,
        IBrokerCatalogStore catalogStore,
        IReceiveEndpointDiagnostics receiveDiagnostics,
        IHostApplicationLifetime hostLifetime,
        IOptions<ServiceBrokerHealthCheckOptions>? options = null,
        IReplyEndpointHost? replyEndpointHost = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(catalogStore);
        ArgumentNullException.ThrowIfNull(receiveDiagnostics);
        ArgumentNullException.ThrowIfNull(hostLifetime);

        _topologyStateProvider = topologyStateProvider;
        _catalogStore = catalogStore;
        _receiveDiagnostics = receiveDiagnostics;
        _hostLifetime = hostLifetime;
        _options = options?.Value ?? new ServiceBrokerHealthCheckOptions();
        _replyEndpointHost = replyEndpointHost;
    }

    /// <inheritdoc />
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        string target = _catalogStore.TargetDescription;
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        Dictionary<string, object> data = CreateBaseHealthData(target, model);

        // 1. Transition /health/ready to Unhealthy immediately on SIGTERM graceful shutdown (SPEC-03 §7.1)
        if (_hostLifetime.ApplicationStopping.IsCancellationRequested)
        {
            return HealthCheckResult.Unhealthy("ServiceBroker.Net.Service is shutting down.", data: data);
        }

        // 1b. Stay Unhealthy (503) until startup topology and any static reply endpoint finish initializing.
        if (!_topologyStateProvider.IsInitialized)
        {
            return HealthCheckResult.Unhealthy(
                $"ServiceBroker.Net.Service topology is still initializing on '{target}'.",
                data: data);
        }

        if (!string.IsNullOrWhiteSpace(model.StaticReplyQueueName)
            && _replyEndpointHost is not null
            && string.IsNullOrWhiteSpace(_replyEndpointHost.ReplyServiceUri))
        {
            return HealthCheckResult.Unhealthy(
                $"ServiceBroker.Net.Service static reply endpoint '{model.StaticReplyQueueName}' is still initializing on '{target}'.",
                data: data);
        }

        // 2. Check in-memory disabled-queue detections first (SQL error 9617)
        IReadOnlyList<string> runtimeDisabled = _receiveDiagnostics.GetDisabledEndpoints();
        if (runtimeDisabled.Count > 0)
        {
            data[DisabledQueuesDataKey] = string.Join(", ", runtimeDisabled);
        }

        try
        {
            bool checkDeadLetterDepth = _options.DegradedDeadLetterQueueThreshold is > 0;
            BrokerReadinessCatalogSnapshot snapshot = await _catalogStore
                .ReadReadinessSnapshotAsync(
                    model.SchemaName,
                    _options.CheckTransmissionQueue,
                    checkDeadLetterDepth,
                    cancellationToken)
                .ConfigureAwait(false);

            // 3. Verify sys.databases.is_broker_enabled = 1 (FR-042)
            data[IsBrokerEnabledDataKey] = snapshot.IsBrokerEnabled;
            if (!snapshot.IsBrokerEnabled)
            {
                return HealthCheckResult.Unhealthy(
                    $"SQL Server Service Broker is disabled on '{target}' (is_broker_enabled = 0).",
                    data: data);
            }

            // 4. Verify all active Service Broker queues in schema have is_receive_enabled = 1 (FR-039, FR-042, IT-REL-05)
            HealthCheckResult? disabledResult = EvaluateQueueStatuses(snapshot.QueueStatuses, runtimeDisabled, data);
            if (disabledResult is not null)
            {
                return disabledResult.Value;
            }

            // 5. Probe sys.transmission_queue and optional DLQ depth thresholds
            List<string> degradedReasons = EvaluateDegradedThresholds(snapshot, data);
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

    private Dictionary<string, object> CreateBaseHealthData(string target, ITopologyModel model) =>
        new(StringComparer.Ordinal)
        {
            [SqlTargetDataKey] = target,
            [SchemaDataKey] = model.SchemaName,
            [ServiceInstanceIdDataKey] = _topologyStateProvider.ServiceInstanceId,
            [ConfiguredEndpointsDataKey] = model.Endpoints.Count,
            [ActiveGrpcStreamsDataKey] = _receiveDiagnostics.ActiveStreamCount,
            [ActiveSqlWorkersDataKey] = _receiveDiagnostics.ActiveSqlWorkerCount,
        };

    private static HealthCheckResult? EvaluateQueueStatuses(
        IReadOnlyDictionary<string, bool> queueStatuses,
        IReadOnlyList<string> runtimeDisabled,
        Dictionary<string, object> data)
    {
        List<string> disabledSqlQueues = queueStatuses
            .Where(static kvp => !kvp.Value)
            .Select(static kvp => kvp.Key)
            .ToList();

        var unconfirmedRuntimeDisabled = new List<string>();
        foreach (string ep in runtimeDisabled)
        {
            string expectedQueue = TopologyModel.FormatEndpointQueueName(ep);
            if (!(queueStatuses.TryGetValue(expectedQueue, out bool isReceiveEnabled) && isReceiveEnabled))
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
        return null;
    }

    private List<string> EvaluateDegradedThresholds(
        BrokerReadinessCatalogSnapshot snapshot,
        Dictionary<string, object> data)
    {
        var degradedReasons = new List<string>();

        if (_options.CheckTransmissionQueue)
        {
            if (snapshot.TransmissionQueueStats.HasValue)
            {
                (long totalCount, long errorCount) = snapshot.TransmissionQueueStats.Value;
                data[TransmissionQueueCountDataKey] = totalCount;
                data[TransmissionQueueErrorCountDataKey] = errorCount;

                if (errorCount > 0)
                {
                    degradedReasons.Add($"{errorCount} message(s) in sys.transmission_queue have non-empty transmission_status errors");
                }

                if (_options.DegradedTransmissionQueueThreshold > 0
                    && totalCount >= _options.DegradedTransmissionQueueThreshold)
                {
                    degradedReasons.Add($"sys.transmission_queue backlog ({totalCount}) reached threshold ({_options.DegradedTransmissionQueueThreshold})");
                }
            }
            else
            {
                data[TransmissionQueueCheckDataKey] = SkippedInsufficientPermissionsValue;
            }
        }

        if (_options.DegradedDeadLetterQueueThreshold is > 0 && snapshot.DeadLetterQueueDepth.HasValue)
        {
            long dlqRows = snapshot.DeadLetterQueueDepth.Value;
            data[DeadLetterQueueDepthDataKey] = dlqRows;
            if (dlqRows >= _options.DegradedDeadLetterQueueThreshold.Value)
            {
                degradedReasons.Add($"Dead-letter queue depth ({dlqRows}) reached threshold ({_options.DegradedDeadLetterQueueThreshold.Value})");
            }
        }

        return degradedReasons;
    }
}
