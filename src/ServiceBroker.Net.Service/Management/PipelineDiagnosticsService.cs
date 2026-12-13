using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Read-only pipeline diagnostics service backing <c>GET /api/v1/diagnostics/overview</c>
/// and the embedded unauthenticated Monitoring WebUI (<c>/</c>, <c>FR-048</c>, <c>FR-049</c>).
/// </summary>
public sealed class PipelineDiagnosticsService
{
    private const string HealthStatusHealthy = "Healthy";
    private const string HealthStatusDegraded = "Degraded";
    private const string HealthStatusUnhealthy = "Unhealthy";

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly ISubscriptionRegistry _subscriptions;
    private readonly EndpointReceiveCoordinator _receiveCoordinator;
    private readonly ManagementOptions _options;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineDiagnosticsService"/> class.
    /// </summary>
    public PipelineDiagnosticsService(
        ITopologyStateProvider topologyStateProvider,
        ISqlConnectionFactory connectionFactory,
        ISubscriptionRegistry subscriptions,
        EndpointReceiveCoordinator receiveCoordinator,
        IOptions<ManagementOptions>? options = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(subscriptions);
        ArgumentNullException.ThrowIfNull(receiveCoordinator);

        _topologyStateProvider = topologyStateProvider;
        _connectionFactory = connectionFactory;
        _subscriptions = subscriptions;
        _receiveCoordinator = receiveCoordinator;
        _options = options?.Value ?? new ManagementOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Captures a live pipeline diagnostics snapshot covering endpoints, queue/DLQ depths, <c>is_receive_enabled</c>,
    /// <c>sys.conversation_endpoints</c> histogram, <c>sys.transmission_queue</c> errors, subscriptions, and connected gRPC clients
    /// (<c>FR-048</c>, <c>FR-049</c>).
    /// </summary>
    public async Task<PipelineOverviewDto> GetOverviewAsync(CancellationToken cancellationToken = default)
    {
        TopologyModel model = _topologyStateProvider.CurrentModel;
        string target = _connectionFactory.DescribeTarget();
        DateTimeOffset now = _timeProvider.GetUtcNow();

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        bool isBrokerEnabled = await SqlBrokerCatalogReader
            .QueryIsBrokerEnabledAsync(connection, cancellationToken)
            .ConfigureAwait(false);
        Dictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats =
            await SqlBrokerCatalogReader
                .QueryQueueStatsAsync(connection, model.SchemaName, cancellationToken)
                .ConfigureAwait(false);
        Dictionary<string, string> queueServiceUris =
            await SqlBrokerCatalogReader
                .QueryQueueServiceUrisAsync(connection, model.SchemaName, cancellationToken)
                .ConfigureAwait(false);

        List<ConversationStateCountDto> conversationStates =
            await SqlBrokerCatalogReader
                .TryQueryConversationStatesAsync(connection, cancellationToken)
                .ConfigureAwait(false);
        List<TransmissionQueueErrorDto> txErrors =
            await SqlBrokerCatalogReader
                .TryQueryTransmissionQueueErrorsAsync(connection, _options.MaxTransmissionQueueErrorsCount, cancellationToken)
                .ConfigureAwait(false);

        IReadOnlyList<SubscriptionDto> subscriptions = await TryListSubscriptionsAsync(model.SchemaName, cancellationToken)
            .ConfigureAwait(false);
        IReadOnlyList<ConnectedClientStreamDto> connectedClients = _receiveCoordinator.GetConnectedClients();

        // Merge configured endpoints + any additional queues discovered dynamically in the schema
        var endpointList = new List<EndpointDiagnosticsDto>(model.Endpoints.Count);
        var seenQueueNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (EndpointTopologyModel ep in model.Endpoints)
        {
            seenQueueNames.Add(ep.QueueName);
            seenQueueNames.Add(ep.DeadLetterQueueName);

            bool hasPrimary = queueStats.TryGetValue(ep.QueueName, out (bool IsReceiveEnabled, long RowCount) primaryStat);
            bool hasDlq = queueStats.TryGetValue(ep.DeadLetterQueueName, out (bool IsReceiveEnabled, long RowCount) dlqStat);
            bool flaggedDisabled = _receiveCoordinator.IsQueueDisabled(ep.EndpointName);

            endpointList.Add(new EndpointDiagnosticsDto(
                EndpointName: ep.EndpointName,
                QueueName: ep.QueueName,
                ServiceUri: ep.ServiceUri,
                DeadLetterQueueName: ep.DeadLetterQueueName,
                DeadLetterServiceUri: ep.DeadLetterServiceUri,
                IsReceiveEnabled: hasPrimary ? primaryStat.IsReceiveEnabled : !flaggedDisabled,
                IsFlaggedDisabled: hasPrimary ? !primaryStat.IsReceiveEnabled : flaggedDisabled,
                QueueDepth: hasPrimary ? primaryStat.RowCount : 0,
                DeadLetterDepth: hasDlq ? dlqStat.RowCount : 0,
                ReceiveBatchCount: _receiveCoordinator.GetReceiveBatchCount(ep.EndpointName)));
        }

        // Surface any provisioned endpoint queues in SQL schema not yet in this replica's local _currentModel
        foreach (KeyValuePair<string, (bool IsReceiveEnabled, long RowCount)> kvp in queueStats.OrderBy(static k => k.Key, StringComparer.OrdinalIgnoreCase))
        {
            string qName = kvp.Key;
            if (seenQueueNames.Contains(qName)
                || string.Equals(qName, model.RetryQueueName, StringComparison.OrdinalIgnoreCase)
                || string.Equals(qName, model.BusInitiatorQueueName, StringComparison.OrdinalIgnoreCase)
                || TopologyModel.IsReplyQueueName(qName)
                || TopologyModel.IsDeadLetterQueueName(qName)
                || !qName.StartsWith(TopologyModel.QueuePrefix, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            queueServiceUris.TryGetValue(qName, out string? discoveredServiceUri);
            string inferredSlug = TopologyModel.ExtractEndpointNameFromServiceOrQueue(qName, discoveredServiceUri, model.ServicePrefix);
            string dlqQueueName = $"{qName}{TopologyModel.DeadLetterQueueSuffix}";
            bool hasDlq = queueStats.TryGetValue(dlqQueueName, out (bool IsReceiveEnabled, long RowCount) dlqStat);
            endpointList.Add(new EndpointDiagnosticsDto(
                EndpointName: inferredSlug,
                QueueName: qName,
                ServiceUri: discoveredServiceUri ?? TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, inferredSlug),
                DeadLetterQueueName: dlqQueueName,
                DeadLetterServiceUri: TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, inferredSlug),
                IsReceiveEnabled: kvp.Value.IsReceiveEnabled,
                IsFlaggedDisabled: !kvp.Value.IsReceiveEnabled,
                QueueDepth: kvp.Value.RowCount,
                DeadLetterDepth: hasDlq ? dlqStat.RowCount : 0,
                ReceiveBatchCount: _receiveCoordinator.GetReceiveBatchCount(inferredSlug)));
        }

        long retryDepth = queueStats.TryGetValue(model.RetryQueueName, out (bool IsReceiveEnabled, long RowCount) retryStat) ? retryStat.RowCount : 0;
        long busDepth = queueStats.TryGetValue(model.BusInitiatorQueueName, out (bool IsReceiveEnabled, long RowCount) busStat) ? busStat.RowCount : 0;

        bool anyQueueDisabled = !isBrokerEnabled
            || endpointList.Any(static e => !e.IsReceiveEnabled || e.IsFlaggedDisabled)
            || queueStats.Values.Any(static q => !q.IsReceiveEnabled);

        string healthStatus = anyQueueDisabled
            ? HealthStatusUnhealthy
            : txErrors.Count > 0 ? HealthStatusDegraded : HealthStatusHealthy;

        return new PipelineOverviewDto(
            ServiceInstanceId: _topologyStateProvider.ServiceInstanceId,
            SqlTarget: target,
            SchemaName: model.SchemaName,
            GeneratedAtUtc: now,
            HealthStatus: healthStatus,
            ReadOnlyMode: _options.ReadOnlyMode,
            PayloadInspectionEnabled: _options.EnablePayloadInspection,
            AllowAdministrativeDialogCleanup: _options.AllowAdministrativeDialogCleanup,
            ActiveGrpcStreams: _receiveCoordinator.ActiveStreamCount,
            ActiveSqlWorkers: _receiveCoordinator.ActiveSqlWorkerCount,
            RetryQueueDepth: retryDepth,
            BusQueueDepth: busDepth,
            Endpoints: endpointList,
            Subscriptions: subscriptions,
            ConnectedClients: connectedClients,
            ConversationStates: conversationStates,
            TransmissionQueueErrors: txErrors);
    }

    private async Task<IReadOnlyList<SubscriptionDto>> TryListSubscriptionsAsync(string schemaName, CancellationToken ct)
    {
        try
        {
            return await _subscriptions.ListSubscriptionsAsync(schemaName, ct).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number is SqlErrorNumbers.InvalidObjectName or SqlErrorNumbers.ObjectPermissionDenied)
        {
            return [];
        }
    }
}
