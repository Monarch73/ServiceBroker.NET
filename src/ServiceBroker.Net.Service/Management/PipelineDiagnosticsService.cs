using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Read-only pipeline diagnostics service backing <c>GET /api/v1/diagnostics/overview</c>
/// and the embedded Monitoring WebUI (<c>/</c>, <c>FR-048</c>, <c>FR-049</c>) with opt-in authentication and RBAC.
/// </summary>
public sealed class PipelineDiagnosticsService
{
    private const string HealthStatusHealthy = "Healthy";
    private const string HealthStatusDegraded = "Degraded";
    private const string HealthStatusUnhealthy = "Unhealthy";

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerCatalogStore _catalogStore;
    private readonly IScheduledMessageStore _scheduledMessageStore;
    private readonly ISubscriptionRegistry _subscriptions;
    private readonly IReceiveEndpointDiagnostics _receiveDiagnostics;
    private readonly ManagementOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly EndpointRoutingResolver? _routingResolver;
    private readonly ITemporaryEndpointStore? _temporaryEndpointStore;
    private readonly IRecurringScheduleStore? _recurringScheduleStore;
    private readonly SqlServerTransportOptions? _transportOptions;

    /// <summary>
    /// Initializes a new instance of the <see cref="PipelineDiagnosticsService"/> class.
    /// </summary>
    public PipelineDiagnosticsService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerCatalogStore catalogStore,
        IScheduledMessageStore scheduledMessageStore,
        ISubscriptionRegistry subscriptions,
        IReceiveEndpointDiagnostics receiveDiagnostics,
        IOptions<ManagementOptions>? options = null,
        TimeProvider? timeProvider = null,
        EndpointRoutingResolver? routingResolver = null,
        ITemporaryEndpointStore? temporaryEndpointStore = null,
        IRecurringScheduleStore? recurringScheduleStore = null,
        IOptions<SqlServerTransportOptions>? transportOptions = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(catalogStore);
        ArgumentNullException.ThrowIfNull(scheduledMessageStore);
        ArgumentNullException.ThrowIfNull(subscriptions);
        ArgumentNullException.ThrowIfNull(receiveDiagnostics);

        _topologyStateProvider = topologyStateProvider;
        _catalogStore = catalogStore;
        _scheduledMessageStore = scheduledMessageStore;
        _subscriptions = subscriptions;
        _receiveDiagnostics = receiveDiagnostics;
        _options = options?.Value ?? new ManagementOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _routingResolver = routingResolver;
        _temporaryEndpointStore = temporaryEndpointStore;
        _recurringScheduleStore = recurringScheduleStore;
        _transportOptions = transportOptions?.Value;
    }

    /// <summary>
    /// Captures a live pipeline diagnostics snapshot covering endpoints, queue/DLQ depths, <c>is_receive_enabled</c>,
    /// <c>sys.conversation_endpoints</c> histogram, <c>sys.transmission_queue</c> errors, subscriptions, and connected gRPC clients
    /// (<c>FR-048</c>, <c>FR-049</c>).
    /// </summary>
    public Task<PipelineOverviewDto> GetOverviewAsync(CancellationToken cancellationToken = default) =>
        GetOverviewAsync(payloadInspectionAuthorized: true, cancellationToken);

    /// <summary>
    /// Captures a live pipeline diagnostics snapshot covering endpoints, queue/DLQ depths, <c>is_receive_enabled</c>,
    /// <c>sys.conversation_endpoints</c> histogram, <c>sys.transmission_queue</c> errors, subscriptions, and connected gRPC clients
    /// (<c>FR-048</c>, <c>FR-049</c>), computing <see cref="PipelineOverviewDto.PayloadInspectionEnabled"/> from both
    /// <see cref="ManagementOptions.EnablePayloadInspection"/> and <paramref name="payloadInspectionAuthorized"/>.
    /// </summary>
    public async Task<PipelineOverviewDto> GetOverviewAsync(
        bool payloadInspectionAuthorized,
        CancellationToken cancellationToken = default)
    {
        bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        string target = _catalogStore.TargetDescription;
        DateTimeOffset now = _timeProvider.GetUtcNow();

        BrokerDiagnosticsCatalogSnapshot snapshot = await _catalogStore
            .ReadDiagnosticsSnapshotAsync(model.SchemaName, _options.MaxTransmissionQueueErrorsCount, cancellationToken)
            .ConfigureAwait(false);

        IReadOnlyList<SubscriptionDto> subscriptions = await TryListSubscriptionsAsync(model.SchemaName, cancellationToken)
            .ConfigureAwait(false);
        IReadOnlyList<TemporaryEndpointRecord> temporaryEndpoints = await TryListTemporaryEndpointsAsync(model.SchemaName, cancellationToken)
            .ConfigureAwait(false);
        IReadOnlyList<ConnectedClientStreamDto> connectedClients = _receiveDiagnostics.GetConnectedClients();

        List<EndpointDiagnosticsDto> endpoints = BuildEndpointDiagnostics(model, snapshot, temporaryEndpoints);
        long retryDepth = GetQueueRowCount(snapshot.QueueStats, model.RetryQueueName);
        long busDepth = GetQueueRowCount(snapshot.QueueStats, model.BusInitiatorQueueName);
        long schedulerQueueDepth = GetQueueRowCount(snapshot.QueueStats, model.SchedulerQueueName);
        long tsqlInitiatorQueueDepth = GetQueueRowCount(snapshot.QueueStats, model.TSqlInitiatorQueueName);
        long pendingScheduledCount = await TryCountPendingScheduledAsync(model.SchemaName, cancellationToken)
            .ConfigureAwait(false);
        long activeRecurringCount = await TryCountActiveRecurringAsync(model.SchemaName, cancellationToken)
            .ConfigureAwait(false);
        string healthStatus = DetermineHealthStatus(snapshot.IsBrokerEnabled, endpoints, snapshot);

        return new PipelineOverviewDto(
            ServiceInstanceId: _topologyStateProvider.ServiceInstanceId,
            SqlTarget: target,
            SchemaName: model.SchemaName,
            GeneratedAtUtc: now,
            HealthStatus: healthStatus,
            ReadOnlyMode: _options.ReadOnlyMode,
            PayloadInspectionEnabled: effectiveInspection,
            AllowAdministrativeDialogCleanup: _options.AllowAdministrativeDialogCleanup,
            ActiveGrpcStreams: _receiveDiagnostics.ActiveStreamCount,
            ActiveSqlWorkers: _receiveDiagnostics.ActiveSqlWorkerCount,
            RetryQueueDepth: retryDepth,
            BusQueueDepth: busDepth,
            SchedulerQueueDepth: schedulerQueueDepth,
            PendingScheduledMessageCount: pendingScheduledCount,
            Endpoints: endpoints,
            Subscriptions: subscriptions,
            ConnectedClients: connectedClients,
            ConversationStates: snapshot.ConversationStates,
            TransmissionQueueErrors: snapshot.TransmissionErrors,
            ActiveRecurringScheduleCount: activeRecurringCount,
            TSqlInitiatorQueueDepth: tsqlInitiatorQueueDepth,
            AlternateEndpoint: string.IsNullOrWhiteSpace(_transportOptions?.AlternateEndpoint)
                ? null
                : _transportOptions.AlternateEndpoint);
    }

    private List<EndpointDiagnosticsDto> BuildEndpointDiagnostics(
        ITopologyModel model,
        BrokerDiagnosticsCatalogSnapshot snapshot,
        IReadOnlyList<TemporaryEndpointRecord> temporaryEndpoints)
    {
        var endpointList = new List<EndpointDiagnosticsDto>(model.Endpoints.Count + temporaryEndpoints.Count);
        var seenQueueNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (EndpointTopologyModel ep in model.Endpoints)
        {
            seenQueueNames.Add(ep.QueueName);
            seenQueueNames.Add(ep.DeadLetterQueueName);
            endpointList.Add(CreateConfiguredEndpointDto(ep, snapshot.QueueStats));
        }

        foreach (TemporaryEndpointRecord temp in temporaryEndpoints)
        {
            seenQueueNames.Add(temp.QueueName);
            if (temp.HasDeadLetterQueue)
            {
                seenQueueNames.Add(temp.DeadLetterQueueName!);
            }
        }

        // Surface any provisioned endpoint queues in SQL schema not yet in this replica's local _currentModel
        foreach (KeyValuePair<string, (bool IsReceiveEnabled, long RowCount)> kvp in snapshot.QueueStats
            .OrderBy(static k => k.Key, StringComparer.OrdinalIgnoreCase))
        {
            if (IsDiscoveredUserEndpointQueue(kvp.Key, model, seenQueueNames))
            {
                endpointList.Add(CreateDiscoveredEndpointDto(kvp.Key, kvp.Value, model, snapshot));
            }
        }

        foreach (TemporaryEndpointRecord temp in temporaryEndpoints
            .OrderBy(static t => t.EndpointName, StringComparer.OrdinalIgnoreCase))
        {
            endpointList.Add(CreateTemporaryEndpointDto(temp, snapshot.QueueStats));
        }

        return endpointList;
    }

    private EndpointDiagnosticsDto CreateTemporaryEndpointDto(
        TemporaryEndpointRecord record,
        IReadOnlyDictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats)
    {
        bool hasPrimary = queueStats.TryGetValue(record.QueueName, out (bool IsReceiveEnabled, long RowCount) primaryStat);
        bool flaggedDisabled = _receiveDiagnostics.IsQueueDisabled(record.EndpointName);
        bool hasDeadLetterQueue = record.HasDeadLetterQueue;
        string dlqQueueName = hasDeadLetterQueue ? record.DeadLetterQueueName! : string.Empty;
        string dlqServiceUri = hasDeadLetterQueue ? record.DeadLetterServiceName! : string.Empty;

        return new EndpointDiagnosticsDto(
            EndpointName: record.EndpointName,
            QueueName: record.QueueName,
            ServiceUri: record.ServiceName,
            DeadLetterQueueName: dlqQueueName,
            DeadLetterServiceUri: dlqServiceUri,
            IsReceiveEnabled: hasPrimary ? primaryStat.IsReceiveEnabled : !flaggedDisabled,
            IsFlaggedDisabled: hasPrimary ? !primaryStat.IsReceiveEnabled : flaggedDisabled,
            QueueDepth: hasPrimary ? primaryStat.RowCount : 0,
            DeadLetterDepth: hasDeadLetterQueue ? GetQueueRowCount(queueStats, dlqQueueName) : 0,
            ReceiveBatchCount: _receiveDiagnostics.GetReceiveBatchCount(record.EndpointName),
            DeadLetterEndpoint: _routingResolver?.Resolve(record.ServiceName)?.DeadLetterEndpoint,
            IsTemporary: true,
            ExpiresAtUtc: record.ExpiresAtUtc,
            OwnerInstanceId: record.OwnerInstanceId,
            HasDeadLetterQueue: hasDeadLetterQueue);
    }

    private EndpointDiagnosticsDto CreateConfiguredEndpointDto(
        EndpointTopologyModel ep,
        IReadOnlyDictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats)
    {
        bool hasPrimary = queueStats.TryGetValue(ep.QueueName, out (bool IsReceiveEnabled, long RowCount) primaryStat);
        bool flaggedDisabled = _receiveDiagnostics.IsQueueDisabled(ep.EndpointName);

        return new EndpointDiagnosticsDto(
            EndpointName: ep.EndpointName,
            QueueName: ep.QueueName,
            ServiceUri: ep.ServiceUri,
            DeadLetterQueueName: ep.DeadLetterQueueName,
            DeadLetterServiceUri: ep.DeadLetterServiceUri,
            IsReceiveEnabled: hasPrimary ? primaryStat.IsReceiveEnabled : !flaggedDisabled,
            IsFlaggedDisabled: hasPrimary ? !primaryStat.IsReceiveEnabled : flaggedDisabled,
            QueueDepth: hasPrimary ? primaryStat.RowCount : 0,
            DeadLetterDepth: GetQueueRowCount(queueStats, ep.DeadLetterQueueName),
            ReceiveBatchCount: _receiveDiagnostics.GetReceiveBatchCount(ep.EndpointName),
            DeadLetterEndpoint: ep.DeadLetterEndpoint ?? _routingResolver?.Resolve(ep.ServiceUri)?.DeadLetterEndpoint);
    }

    private static bool IsDiscoveredUserEndpointQueue(
        string queueName,
        ITopologyModel model,
        HashSet<string> seenQueueNames) =>
        !seenQueueNames.Contains(queueName)
        && !string.Equals(queueName, model.RetryQueueName, StringComparison.OrdinalIgnoreCase)
        && !string.Equals(queueName, model.BusInitiatorQueueName, StringComparison.OrdinalIgnoreCase)
        && !string.Equals(queueName, model.SchedulerQueueName, StringComparison.OrdinalIgnoreCase)
        && !string.Equals(queueName, model.TSqlInitiatorQueueName, StringComparison.OrdinalIgnoreCase)
        && !TopologyModel.IsReplyQueueName(queueName)
        && !TopologyModel.IsDeadLetterQueueName(queueName)
        && queueName.StartsWith(TopologyModel.QueuePrefix, StringComparison.OrdinalIgnoreCase);

    private EndpointDiagnosticsDto CreateDiscoveredEndpointDto(
        string queueName,
        (bool IsReceiveEnabled, long RowCount) stat,
        ITopologyModel model,
        BrokerDiagnosticsCatalogSnapshot snapshot)
    {
        snapshot.QueueServiceUris.TryGetValue(queueName, out string? discoveredServiceUri);
        string inferredSlug = TopologyModel.ExtractEndpointNameFromServiceOrQueue(
            queueName,
            discoveredServiceUri,
            model.ServicePrefix);
        string dlqQueueName = $"{queueName}{TopologyModel.DeadLetterQueueSuffix}";

        string serviceUri = discoveredServiceUri ?? TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, inferredSlug);

        return new EndpointDiagnosticsDto(
            EndpointName: inferredSlug,
            QueueName: queueName,
            ServiceUri: serviceUri,
            DeadLetterQueueName: dlqQueueName,
            DeadLetterServiceUri: TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, inferredSlug),
            IsReceiveEnabled: stat.IsReceiveEnabled,
            IsFlaggedDisabled: !stat.IsReceiveEnabled,
            QueueDepth: stat.RowCount,
            DeadLetterDepth: GetQueueRowCount(snapshot.QueueStats, dlqQueueName),
            ReceiveBatchCount: _receiveDiagnostics.GetReceiveBatchCount(inferredSlug),
            DeadLetterEndpoint: _routingResolver?.Resolve(serviceUri)?.DeadLetterEndpoint);
    }

    private static string DetermineHealthStatus(
        bool isBrokerEnabled,
        IReadOnlyList<EndpointDiagnosticsDto> endpoints,
        BrokerDiagnosticsCatalogSnapshot snapshot)
    {
        bool anyQueueDisabled = !isBrokerEnabled
            || endpoints.Any(static e => !e.IsReceiveEnabled || e.IsFlaggedDisabled)
            || snapshot.QueueStats.Values.Any(static q => !q.IsReceiveEnabled);

        if (anyQueueDisabled)
        {
            return HealthStatusUnhealthy;
        }

        return snapshot.TransmissionErrors.Count > 0 ? HealthStatusDegraded : HealthStatusHealthy;
    }

    private static long GetQueueRowCount(
        IReadOnlyDictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats,
        string queueName) =>
        queueStats.TryGetValue(queueName, out (bool IsReceiveEnabled, long RowCount) stat) ? stat.RowCount : 0;

    private async Task<IReadOnlyList<SubscriptionDto>> TryListSubscriptionsAsync(string schemaName, CancellationToken ct)
    {
        try
        {
            return await _subscriptions.ListSubscriptionsAsync(schemaName, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsInvalidObjectName(ex) || SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            return [];
        }
    }

    private async Task<IReadOnlyList<TemporaryEndpointRecord>> TryListTemporaryEndpointsAsync(
        string schemaName,
        CancellationToken ct)
    {
        if (_temporaryEndpointStore is null)
        {
            return [];
        }

        try
        {
            return await _temporaryEndpointStore.ListAsync(schemaName, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsInvalidObjectName(ex) || SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            return [];
        }
    }

    private async Task<long> TryCountPendingScheduledAsync(string schemaName, CancellationToken ct)
    {
        try
        {
            return await _scheduledMessageStore.CountPendingAsync(schemaName, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsInvalidObjectName(ex) || SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            return 0;
        }
    }

    private async Task<long> TryCountActiveRecurringAsync(string schemaName, CancellationToken ct)
    {
        if (_recurringScheduleStore is null)
        {
            return 0;
        }

        try
        {
            RecurringScheduleCounts counts = await _recurringScheduleStore.GetCountsAsync(schemaName, ct).ConfigureAwait(false);
            return counts.ActiveCount;
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsInvalidObjectName(ex) || SqlTransientErrorDetector.IsPermissionDenied(ex))
        {
            return 0;
        }
    }
}
