using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Operational management and diagnostics engine backing both the OpenAPI Management REST API (<c>/api/v1/...</c>, <c>FR-049</c>)
/// and the embedded unauthenticated Monitoring WebUI (<c>/</c>, <c>FR-048</c>, <c>ADR-012</c>).
/// </summary>
public sealed partial class ServiceBrokerManagementService
{
    private const int ReplayScanMultiplier = 4;
    private const int MaxReplayScanCount = 2_000;
    private const int DeadLetterPurgeBatchSize = 64;
    private const int MaxDialogLifetimeSeconds = int.MaxValue;
    private const int DefaultLifetimeDetectionHorizonYears = 50;
    private const string SqlMinValidSecurityTimestamp = "1900-01-02";
    private const string SqlMaxDateTimeLiteral = "9999-12-31";
    private const string HealthStatusHealthy = "Healthy";
    private const string HealthStatusDegraded = "Degraded";
    private const string HealthStatusUnhealthy = "Unhealthy";

    private static readonly string[] FaultHeadersToStripOnReplay =
    [
        ServiceBrokerHeaders.FaultExceptionType,
        ServiceBrokerHeaders.FaultMessage,
        ServiceBrokerHeaders.FaultStackTrace,
        ServiceBrokerHeaders.FaultTimestamp,
        ServiceBrokerHeaders.FaultHost,
        ServiceBrokerHeaders.RetryCount,
    ];

    private static readonly HashSet<string> SensitiveHeaderExactNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
        "api-key",
        "x-auth-token",
        "x-access-token",
        ServiceBrokerHeaders.FaultStackTrace,
    };

    private static readonly string[] SensitiveHeaderSubstrings =
    [
        "secret",
        "password",
        "token",
    ];

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly IDialogPool _dialogPool;
    private readonly ISubscriptionRegistry _subscriptions;
    private readonly EndpointReceiveCoordinator _receiveCoordinator;
    private readonly TopologyProvisioner _provisioner;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly DeadLetterRouter _deadLetterRouter;
    private readonly IMessageSerializer _serializer;
    private readonly SqlServerTransportOptions _transportOptions;
    private readonly ManagementOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ServiceBrokerManagementService>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerManagementService"/> class.
    /// </summary>
    public ServiceBrokerManagementService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        ISqlConnectionFactory connectionFactory,
        IServiceBrokerTransport transport,
        IDialogPool dialogPool,
        ISubscriptionRegistry subscriptions,
        EndpointReceiveCoordinator receiveCoordinator,
        TopologyProvisioner provisioner,
        ServiceBrokerSystemMessageHandler systemHandler,
        DeadLetterRouter deadLetterRouter,
        IMessageSerializer serializer,
        IOptions<SqlServerTransportOptions> transportOptions,
        IOptions<ManagementOptions>? options = null,
        IHostEnvironment? hostEnvironment = null,
        ILogger<ServiceBrokerManagementService>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(subscriptions);
        ArgumentNullException.ThrowIfNull(receiveCoordinator);
        ArgumentNullException.ThrowIfNull(provisioner);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(transportOptions);

        _topologyStateProvider = topologyStateProvider;
        _dispatcher = dispatcher;
        _connectionFactory = connectionFactory;
        _transport = transport;
        _dialogPool = dialogPool;
        _subscriptions = subscriptions;
        _receiveCoordinator = receiveCoordinator;
        _provisioner = provisioner;
        _systemHandler = systemHandler;
        _deadLetterRouter = deadLetterRouter;
        _serializer = serializer;
        _transportOptions = transportOptions.Value;
        _options = options?.Value ?? new ManagementOptions();
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;

        if (_options.EnablePayloadInspection && _logger is not null && hostEnvironment is not null && !hostEnvironment.IsDevelopment())
        {
            LogPayloadInspectionEnabledWarning(_logger, hostEnvironment.EnvironmentName);
        }
    }

    /// <summary>Gets the active <see cref="ManagementOptions"/>.</summary>
    public ManagementOptions Options => _options;

    /// <summary>
    /// Generates a deterministic, idempotent, credential-free T-SQL provisioning script (with optional least-privilege grants)
    /// (<c>FR-049</c>, <c>NFR-020</c>).
    /// </summary>
    public TopologyScriptResponse GenerateTopologyScript(string? grantRole = null)
    {
        TopologyModel model = _topologyStateProvider.CurrentModel;
        string? normalizedRole = string.IsNullOrWhiteSpace(grantRole) ? null : grantRole.Trim();
        string script = TopologyScriptGenerator.GenerateProvisioningScript(model, normalizedRole);
        return new TopologyScriptResponse(
            SchemaName: model.SchemaName,
            SchemaVersion: TopologyModel.CurrentSchemaVersion,
            GrantRole: normalizedRole,
            Script: script);
    }

    /// <summary>
    /// Executes a live <see cref="ProvisioningMode.ValidateOnly"/> catalog audit against SQL Server (<c>FR-049</c>).
    /// </summary>
    public async Task<TopologyValidationReport> ValidateTopologyAsync(CancellationToken cancellationToken = default)
    {
        TopologyModel model = _topologyStateProvider.CurrentModel;
        string target = _connectionFactory.DescribeTarget();
        TopologyOptions validateOptions = _transportOptions.ToTopologyOptions(
            model.Endpoints.Select(static e => new EndpointTopologyDefinition(e.EndpointName, e.EnableNativePoisonMessageHandling)));
        validateOptions.ProvisioningMode = ProvisioningMode.ValidateOnly;

        try
        {
            TopologyProvisioningResult result = await _provisioner
                .ProvisionAsync(model, validateOptions, cancellationToken)
                .ConfigureAwait(false);

            return new TopologyValidationReport(
                IsValid: true,
                SqlTarget: target,
                DatabaseName: result.DatabaseName,
                EngineEdition: result.EngineEdition,
                SchemaVersion: result.SchemaVersion,
                MissingObjects: [],
                Errors: []);
        }
        catch (TopologyValidationException ex)
        {
            return new TopologyValidationReport(
                IsValid: false,
                SqlTarget: target,
                DatabaseName: null,
                EngineEdition: null,
                SchemaVersion: null,
                MissingObjects: ex.MissingObjects,
                Errors: [SensitiveDataRedactor.ScrubSecrets(ex.Message)]);
        }
        catch (ServiceBrokerException ex)
        {
            return new TopologyValidationReport(
                IsValid: false,
                SqlTarget: target,
                DatabaseName: null,
                EngineEdition: null,
                SchemaVersion: null,
                MissingObjects: [],
                Errors: [SensitiveDataRedactor.ScrubSecrets(ex.Message)]);
        }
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
            if (hasPrimary && primaryStat.IsReceiveEnabled)
            {
                _receiveCoordinator.ClearQueueDisabled(ep.EndpointName);
            }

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
            string inferredSlug = ExtractEndpointNameFromServiceOrQueue(qName, discoveredServiceUri, model.ServicePrefix);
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

    /// <summary>
    /// Non-destructively peeks up to <paramref name="maxCount"/> messages from the endpoint's native DLQ queue
    /// (<c>[sb].[q_{endpoint}_dlq]</c>), strictly redacting raw payloads unless <see cref="ManagementOptions.EnablePayloadInspection"/> is enabled
    /// (<c>FR-049</c>, <c>NFR-011</c>, <c>ADR-012</c>).
    /// </summary>
    public async Task<DeadLetterPeekResponse> PeekDeadLettersAsync(
        string endpointName,
        int? maxCount = null,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        int requestedCount = maxCount ?? _options.DefaultDeadLetterPeekCount;
        int clampedMax = Math.Clamp(requestedCount, 1, _options.MaxDeadLetterPeekCount);
        string dlqQueueName = TopologyModel.FormatEndpointDeadLetterQueueName(validEndpoint);
        TopologyModel model = _topologyStateProvider.CurrentModel;
        string qualifiedDlq = SqlIdentifierValidator.FormatSchemaQualifiedObject(model.SchemaName, dlqQueueName);

        var items = new List<DeadLetterSummaryDto>();

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"""
             SELECT TOP (@maxCount)
                 conversation_handle,
                 message_sequence_number,
                 message_type_name,
                 message_body
             FROM {qualifiedDlq}
             WHERE message_type_name = @dlqMessageType
             ORDER BY queuing_order ASC;
             """,
            connection);
        cmd.Parameters.Add(new SqlParameter("@maxCount", SqlDbType.Int) { Value = clampedMax });
        cmd.Parameters.Add(new SqlParameter("@dlqMessageType", SqlDbType.NVarChar, 256)
        {
            Value = model.DlqMessageTypeUri,
        });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            Guid handle = reader.GetGuid(0);
            long seq = reader.GetInt64(1);
            string msgTypeName = reader.GetString(2);
            byte[] body = reader.IsDBNull(3) ? [] : reader.GetFieldValue<byte[]>(3);

            if (!string.Equals(msgTypeName, model.DlqMessageTypeUri, StringComparison.Ordinal))
            {
                continue;
            }

            items.Add(MapDeadLetterToSummaryDto(handle, seq, body, _options.EnablePayloadInspection, validEndpoint, _timeProvider));
        }

        return new DeadLetterPeekResponse(
            EndpointName: validEndpoint,
            PayloadInspectionEnabled: _options.EnablePayloadInspection,
            Count: items.Count,
            Messages: items);
    }

    /// <summary>
    /// Transactionally replays valid dead-letter messages from <c>[sb].[q_{endpoint}_dlq]</c> back to the endpoint's primary service
    /// inside a single SQL transaction, stripping fault headers and preserving corrupt or unselected messages (<c>FR-049</c>, <c>SPEC-08</c> §5).
    /// </summary>
    public async Task<DeadLetterReplayResponse> ReplayDeadLettersAsync(
        string endpointName,
        DeadLetterReplayRequest? request = null,
        CancellationToken cancellationToken = default)
    {
        EnsureWriteAllowed("DLQ replay");

        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        request ??= new DeadLetterReplayRequest();
        int clampedMax = Math.Clamp(request.MaxCount, 1, _options.MaxDeadLetterReplayCount);
        HashSet<Guid>? filterIds = request.MessageIds is { Count: > 0 } ? [.. request.MessageIds] : null;

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        TopologyModel model = _topologyStateProvider.CurrentModel;
        EndpointTopologyModel endpointModel = TopologyModel.BuildEndpointModel(
            model.ServicePrefix,
            validEndpoint,
            enableNativePoisonMessageHandling: true);
        string dlqQueueName = endpointModel.DeadLetterQueueName;
        string targetServiceUri = endpointModel.ServiceUri;

        var replayedIds = new List<Guid>();
        int skippedUnparseable = 0;
        var preservedRawBodies = new List<ReadOnlyMemory<byte>>();
        DateTimeOffset now = _timeProvider.GetUtcNow();

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);
        SqlBrokerTransactionContext txContext = SqlBrokerTransactionContext.Wrap(connection, transaction);

        int scanned = 0;
        int maxScan = Math.Min(clampedMax * ReplayScanMultiplier, MaxReplayScanCount);

        while (replayedIds.Count < clampedMax && scanned < maxScan)
        {
            IReadOnlyList<ReceivedBrokerMessage> batch = await _transport.ReceiveBatchAsync(
                txContext,
                model.SchemaName,
                dlqQueueName,
                batchSize: 1,
                waitTimeoutMs: 0,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            if (batch.Count == 0)
            {
                break;
            }

            scanned++;
            ReceivedBrokerMessage raw = batch[0];

            if (await _systemHandler.TryHandleAsync(txContext, raw, cancellationToken: cancellationToken)
                .ConfigureAwait(false))
            {
                continue;
            }

            DeadLetterEnvelope? dlqEnvelope = TryDeserializeDlq(raw.MessageBody);
            if (dlqEnvelope?.OriginalEnvelope is null)
            {
                skippedUnparseable++;
                preservedRawBodies.Add(raw.MessageBody);
                continue;
            }

            if (filterIds is not null && !filterIds.Contains(dlqEnvelope.OriginalEnvelope.MessageId))
            {
                preservedRawBodies.Add(raw.MessageBody);
                continue;
            }

            MessageEnvelope cleanEnvelope = PrepareReplayedEnvelope(dlqEnvelope.OriginalEnvelope, now);
            ReadOnlyMemory<byte> replayedBytes = _serializer.SerializeEnvelope(cleanEnvelope);
            cleanEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.PartitionKey, out string? partitionKey);

            await _dispatcher.SendOnTransactionAsync(
                txContext,
                targetServiceUri,
                replayedBytes,
                partitionKey,
                cancellationToken).ConfigureAwait(false);

            replayedIds.Add(cleanEnvelope.MessageId);
        }

        // Preserve any corrupt or non-selected entries verbatim back onto the DLQ atomically on the same transaction
        foreach (ReadOnlyMemory<byte> rawBody in preservedRawBodies)
        {
            await _deadLetterRouter.RequeueRawDeadLetterAsync(
                model,
                endpointModel,
                txContext,
                rawBody,
                cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

        return new DeadLetterReplayResponse(
            EndpointName: validEndpoint,
            ReplayedCount: replayedIds.Count,
            SkippedUnparseableCount: skippedUnparseable,
            ReplayedMessageIds: replayedIds);
    }

    /// <summary>
    /// Transactionally purges messages from <c>[sb].[q_{endpoint}_dlq]</c> (<c>FR-049</c>).
    /// Requires explicit confirmation (<c>Confirm = true</c>) and <c>ReadOnlyMode = false</c>.
    /// </summary>
    public async Task<DeadLetterPurgeResponse> PurgeDeadLettersAsync(
        string endpointName,
        DeadLetterPurgeRequest? request,
        CancellationToken cancellationToken = default)
    {
        EnsureWriteAllowed("DLQ purge");

        if (request is null || !request.Confirm)
        {
            throw new ManagementOperationValidationException("DLQ purge requires explicit confirmation (confirm = true).");
        }

        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        int clampedMax = Math.Clamp(request.MaxCount, 1, _options.MaxDeadLetterPurgeCount);
        string dlqQueueName = TopologyModel.FormatEndpointDeadLetterQueueName(validEndpoint);
        TopologyModel model = _topologyStateProvider.CurrentModel;

        int purged = 0;

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);
        SqlBrokerTransactionContext txContext = SqlBrokerTransactionContext.Wrap(connection, transaction);

        while (purged < clampedMax)
        {
            int take = Math.Min(DeadLetterPurgeBatchSize, clampedMax - purged);
            IReadOnlyList<ReceivedBrokerMessage> batch = await _transport.ReceiveBatchAsync(
                txContext,
                model.SchemaName,
                dlqQueueName,
                batchSize: take,
                waitTimeoutMs: 0,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            if (batch.Count == 0)
            {
                break;
            }

            foreach (ReceivedBrokerMessage msg in batch)
            {
                if (!await _systemHandler.TryHandleAsync(txContext, msg, cancellationToken: cancellationToken)
                    .ConfigureAwait(false))
                {
                    purged++;
                }
            }
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return new DeadLetterPurgeResponse(validEndpoint, purged);
    }

    /// <summary>Lists all durable rows in <c>[sb].[Subscriptions]</c> (<c>FR-049</c>).</summary>
    public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(CancellationToken cancellationToken = default) =>
        _subscriptions.ListSubscriptionsAsync(_topologyStateProvider.CurrentModel.SchemaName, cancellationToken);

    /// <summary>Permanently retires a subscription row in <c>[sb].[Subscriptions]</c> (<c>FR-049</c>).</summary>
    public Task<bool> DeleteSubscriptionAsync(DeleteSubscriptionRequest request, CancellationToken cancellationToken = default)
    {
        EnsureWriteAllowed("subscription deletion");
        ArgumentNullException.ThrowIfNull(request);

        if (string.IsNullOrWhiteSpace(request.MessageType) || string.IsNullOrWhiteSpace(request.SubscriberService))
        {
            throw new ManagementOperationValidationException("Both messageType and subscriberService are required.");
        }

        return _subscriptions.DeleteSubscriptionAsync(
            _topologyStateProvider.CurrentModel.SchemaName,
            request.MessageType,
            request.SubscriberService,
            cancellationToken);
    }

    /// <summary>
    /// Explicitly gated administrative cleanup of stale orphaned Service Broker dialogs (<c>ADR-003</c>, <c>ADR-012</c>, <c>FR-049</c>).
    /// This is the SOLE administrative operation permitted to execute <c>END CONVERSATION WITH CLEANUP</c>, and ONLY when
    /// <see cref="ManagementOptions.ReadOnlyMode"/> is <see langword="false"/>,
    /// <see cref="ManagementOptions.AllowAdministrativeDialogCleanup"/> is <see langword="true"/>,
    /// <see cref="CleanupDialogsRequest.ConfirmForce"/> is <see langword="true"/>, and
    /// <see cref="CleanupDialogsRequest.OlderThanMinutes"/> is strictly greater than zero.
    /// </summary>
    public async Task<CleanupDialogsResponse> CleanupOrphanedDialogsAsync(
        CleanupDialogsRequest? request,
        CancellationToken cancellationToken = default)
    {
        EnsureWriteAllowed("administrative dialog cleanup");

        if (!_options.AllowAdministrativeDialogCleanup)
        {
            throw new ManagementOperationForbiddenException(
                "Administrative dialog cleanup is disabled. Enable ManagementOptions.AllowAdministrativeDialogCleanup = true to opt in (ADR-012).");
        }

        if (request is null || !request.ConfirmForce)
        {
            throw new ManagementOperationValidationException(
                "Administrative dialog cleanup requires explicit double-confirmation (confirmForce = true).");
        }

        if (request.OlderThanMinutes <= 0)
        {
            throw new ManagementOperationValidationException(
                "olderThanMinutes must be strictly greater than 0.");
        }

        int maxDialogs = Math.Clamp(request.MaxDialogs, 1, _options.MaxDialogCleanupCount);
        TopologyModel model = _topologyStateProvider.CurrentModel;
        string servicePrefix = $"{model.ServicePrefix}/";
        string dialogPoolTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            model.SchemaName,
            TopologyModel.DialogPoolTableName);
        var staleHandles = new List<Guid>();

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        string selectStaleDialogsSql = string.Create(
            CultureInfo.InvariantCulture,
            $"""
             SELECT TOP (@maxDialogs) ce.conversation_handle
             FROM sys.conversation_endpoints AS ce
             LEFT JOIN {dialogPoolTable} AS dp ON dp.[ConversationHandle] = ce.conversation_handle
             WHERE LEFT(ce.far_service, LEN(@servicePrefix)) = @servicePrefix
               AND ce.state IN ('ER', 'DI', 'DO')
               AND (
                   (dp.[ConversationHandle] IS NOT NULL AND dp.[CreatedAtUtc] < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                   OR (dp.[ConversationHandle] IS NULL AND (
                       (ce.security_timestamp > CAST('{SqlMinValidSecurityTimestamp}' AS DATETIME) AND ce.security_timestamp < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                       OR ce.lifetime < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                       OR (CASE WHEN ce.lifetime > DATEADD(YEAR, {DefaultLifetimeDetectionHorizonYears}, SYSUTCDATETIME()) THEN DATEADD(SECOND, -{MaxDialogLifetimeSeconds}, ce.lifetime) ELSE CAST('{SqlMaxDateTimeLiteral}' AS DATETIME) END) < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                   ))
               );
             """);

        await using (var selectCmd = new SqlCommand(
            selectStaleDialogsSql,
            connection,
            transaction))
        {
            selectCmd.Parameters.Add(new SqlParameter("@maxDialogs", SqlDbType.Int) { Value = maxDialogs });
            selectCmd.Parameters.Add(new SqlParameter("@servicePrefix", SqlDbType.NVarChar, 256) { Value = servicePrefix });
            selectCmd.Parameters.Add(new SqlParameter("@olderThanMinutes", SqlDbType.Int) { Value = request.OlderThanMinutes });

            await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                staleHandles.Add(reader.GetGuid(0));
            }
        }

        int cleaned = 0;
        var cleanedHandles = new List<Guid>(staleHandles.Count);
        foreach (Guid handle in staleHandles)
        {
            // Explicitly gated administrative recovery ONLY (ADR-003, ADR-012; never called from automated messaging runtime)
            try
            {
                await using var cleanupCmd = new SqlCommand("END CONVERSATION @handle WITH CLEANUP;", connection, transaction);
                cleanupCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = handle });
                await cleanupCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                cleanedHandles.Add(handle);
                cleaned++;
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Dialog already closed/cleaned concurrently before cleanup executed.
            }
        }

        SqlBrokerTransactionContext txContext = SqlBrokerTransactionContext.Wrap(connection, transaction);
        foreach (Guid handle in cleanedHandles)
        {
            await _dialogPool
                .InvalidateHandleAsync(model.SchemaName, handle, txContext, cancellationToken)
                .ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

        if (_logger is not null && cleaned > 0)
        {
            LogAdministrativeDialogCleanup(_logger, cleaned, request.OlderThanMinutes);
        }

        return new CleanupDialogsResponse(cleaned, request.OlderThanMinutes);
    }

    /// <summary>
    /// Maps raw DLQ bytes to <see cref="DeadLetterSummaryDto"/>, enforcing <c>NFR-011</c> payload redaction when
    /// <paramref name="includePayload"/> is <see langword="false"/>.
    /// </summary>
    internal static DeadLetterSummaryDto MapDeadLetterToSummaryDto(
        Guid handle,
        long sequenceNumber,
        byte[] body,
        bool includePayload,
        string fallbackEndpoint,
        TimeProvider? timeProvider = null)
    {
        DeadLetterEnvelope? parsed = TryDeserializeDlq(body);
        if (parsed is null)
        {
            return new DeadLetterSummaryDto(
                QueueConversationHandle: handle,
                QueueMessageSequenceNumber: sequenceNumber,
                MessageId: null,
                MessageType: null,
                CorrelationId: null,
                DeadLetteredAtUtc: (timeProvider ?? TimeProvider.System).GetUtcNow(),
                Reason: DeadLetterReason.DeserializationFailed,
                OriginalEndpoint: fallbackEndpoint,
                ExceptionType: typeof(MessageSerializationException).FullName!,
                FaultMessage: "Dead-letter entry could not be deserialized as a canonical DeadLetterEnvelope.",
                RetryAttempts: 0,
                RedeliveryAttempts: 0,
                HostName: string.Empty,
                Headers: null,
                Payload: null,
                RawBodyBase64: includePayload && body.Length > 0 ? Convert.ToBase64String(body) : null,
                PayloadRedacted: !includePayload);
        }

        return new DeadLetterSummaryDto(
            QueueConversationHandle: handle,
            QueueMessageSequenceNumber: sequenceNumber,
            MessageId: parsed.OriginalEnvelope?.MessageId,
            MessageType: parsed.OriginalEnvelope?.MessageType,
            CorrelationId: parsed.OriginalEnvelope?.CorrelationId,
            DeadLetteredAtUtc: parsed.DeadLetteredAt,
            Reason: parsed.Reason,
            OriginalEndpoint: parsed.OriginalEndpoint,
            ExceptionType: parsed.Fault.ExceptionType,
            FaultMessage: SensitiveDataRedactor.ScrubSecrets(parsed.Fault.Message),
            RetryAttempts: parsed.Fault.RetryAttempts,
            RedeliveryAttempts: parsed.Fault.RedeliveryAttempts,
            HostName: parsed.Fault.HostName,
            Headers: SanitizeHeadersForDto(parsed.OriginalEnvelope?.Headers, includePayload),
            Payload: includePayload ? parsed.OriginalEnvelope?.Payload : null,
            RawBodyBase64: includePayload ? parsed.RawBodyBase64 : null,
            PayloadRedacted: !includePayload);
    }

    private static IReadOnlyDictionary<string, string>? SanitizeHeadersForDto(
        IReadOnlyDictionary<string, string>? headers,
        bool includePayload)
    {
        if (headers is null || headers.Count == 0)
        {
            return headers;
        }

        var sanitized = new Dictionary<string, string>(headers.Count, StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, string> kvp in headers)
        {
            sanitized[kvp.Key] = !includePayload && IsSensitiveHeaderKey(kvp.Key)
                ? SensitiveDataRedactor.RedactedPlaceholder
                : SensitiveDataRedactor.ScrubSecrets(kvp.Value);
        }

        return sanitized;
    }

    private static bool IsSensitiveHeaderKey(string key) =>
        SensitiveHeaderExactNames.Contains(key)
        || SensitiveHeaderSubstrings.Any(s => key.Contains(s, StringComparison.OrdinalIgnoreCase));

    private static MessageEnvelope PrepareReplayedEnvelope(MessageEnvelope original, DateTimeOffset replayedAtUtc)
    {
        var headers = new Dictionary<string, string>(original.Headers, StringComparer.OrdinalIgnoreCase);
        foreach (string faultHeader in FaultHeadersToStripOnReplay)
        {
            headers.Remove(faultHeader);
        }

        if (!headers.ContainsKey(ServiceBrokerHeaders.OriginalMessageId))
        {
            headers[ServiceBrokerHeaders.OriginalMessageId] = original.MessageId.ToString("D");
        }

        headers[ServiceBrokerHeaders.RedeliveryCount] = "0";
        headers[ServiceBrokerHeaders.ReplayedAt] = replayedAtUtc.ToString("O", CultureInfo.InvariantCulture);

        return original with { Headers = headers };
    }

    private static DeadLetterEnvelope? TryDeserializeDlq(ReadOnlyMemory<byte> body)
    {
        if (body.IsEmpty)
        {
            return null;
        }

        try
        {
            return DeadLetterRouter.DeserializeDeadLetterEnvelope(body);
        }
        catch (Exception ex) when (ex is JsonException or MessageSerializationException)
        {
            return null;
        }
    }

    private void EnsureWriteAllowed(string operationName)
    {
        if (_options.ReadOnlyMode)
        {
            throw new ManagementOperationForbiddenException(
                $"Management operation '{operationName}' is blocked because ManagementOptions.ReadOnlyMode is enabled.");
        }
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

    internal static string ExtractEndpointNameFromServiceOrQueue(
        string queueName,
        string? serviceUri,
        string servicePrefix) =>
        TopologyModel.ExtractEndpointNameFromServiceOrQueue(queueName, serviceUri, servicePrefix);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.PayloadInspectionEnabledWarning,
        EventName = "PayloadInspectionEnabledWarning",
        Level = LogLevel.Warning,
        Message = "ManagementOptions.EnablePayloadInspection is enabled in environment '{EnvironmentName}'; raw message payloads will be exposed on the unauthenticated Management API and WebUI (NFR-011).")]
    private static partial void LogPayloadInspectionEnabledWarning(ILogger logger, string environmentName);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.AdministrativeDialogCleanupExecuted,
        EventName = "AdministrativeDialogCleanupExecuted",
        Level = LogLevel.Warning,
        Message = "Administrative END CONVERSATION WITH CLEANUP terminated {CleanedUpCount} orphaned dialog(s) older than {OlderThanMinutes} minute(s).")]
    private static partial void LogAdministrativeDialogCleanup(ILogger logger, int cleanedUpCount, int olderThanMinutes);
}
