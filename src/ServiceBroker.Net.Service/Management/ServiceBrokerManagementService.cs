using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Exception thrown when a Management REST API operation is forbidden by configuration guardrails
/// (e.g., <see cref="ManagementOptions.ReadOnlyMode"/> or <see cref="ManagementOptions.AllowAdministrativeDialogCleanup"/> disabled).
/// </summary>
public sealed class ManagementOperationForbiddenException(string message) : ServiceBrokerException(message);

/// <summary>
/// Exception thrown when a Management REST API request fails explicit validation or confirmation requirements.
/// </summary>
public sealed class ManagementOperationValidationException(string message) : ServiceBrokerException(message);

/// <summary>
/// Operational management and diagnostics engine backing both the OpenAPI Management REST API (<c>/api/v1/...</c>, <c>FR-049</c>)
/// and the embedded unauthenticated Monitoring WebUI (<c>/</c>, <c>FR-048</c>, <c>ADR-012</c>).
/// </summary>
public sealed partial class ServiceBrokerManagementService
{
    private static readonly string[] FaultHeadersToStripOnReplay =
    [
        ServiceBrokerHeaders.FaultExceptionType,
        ServiceBrokerHeaders.FaultMessage,
        ServiceBrokerHeaders.FaultStackTrace,
        ServiceBrokerHeaders.FaultTimestamp,
        ServiceBrokerHeaders.FaultHost,
        ServiceBrokerHeaders.RetryCount,
    ];

    private readonly BrokerEngine _engine;
    private readonly EndpointReceiveCoordinator _receiveCoordinator;
    private readonly TopologyProvisioner _provisioner;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly DeadLetterRouter _deadLetterRouter;
    private readonly IMessageSerializer _serializer;
    private readonly ManagementOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ServiceBrokerManagementService>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerManagementService"/> class.
    /// </summary>
    public ServiceBrokerManagementService(
        BrokerEngine engine,
        EndpointReceiveCoordinator receiveCoordinator,
        TopologyProvisioner provisioner,
        ServiceBrokerSystemMessageHandler systemHandler,
        DeadLetterRouter deadLetterRouter,
        IMessageSerializer serializer,
        IOptions<ManagementOptions>? options = null,
        IHostEnvironment? hostEnvironment = null,
        ILogger<ServiceBrokerManagementService>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(receiveCoordinator);
        ArgumentNullException.ThrowIfNull(provisioner);
        ArgumentNullException.ThrowIfNull(systemHandler);
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        ArgumentNullException.ThrowIfNull(serializer);

        _engine = engine;
        _receiveCoordinator = receiveCoordinator;
        _provisioner = provisioner;
        _systemHandler = systemHandler;
        _deadLetterRouter = deadLetterRouter;
        _serializer = serializer;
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
        TopologyModel model = _engine.CurrentModel;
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
        TopologyModel model = _engine.CurrentModel;
        string target = _engine.ConnectionFactory.DescribeTarget();
        TopologyOptions validateOptions = _engine.Options.ToTopologyOptions(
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
        TopologyModel model = _engine.CurrentModel;
        string target = _engine.ConnectionFactory.DescribeTarget();
        DateTimeOffset now = _timeProvider.GetUtcNow();

        await using SqlConnection connection = await _engine.ConnectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        bool isBrokerEnabled = await QueryIsBrokerEnabledAsync(connection, cancellationToken).ConfigureAwait(false);
        Dictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats =
            await QueryQueueStatsAsync(connection, model.SchemaName, cancellationToken).ConfigureAwait(false);
        Dictionary<string, string> queueServiceUris =
            await QueryQueueServiceUrisAsync(connection, model.SchemaName, cancellationToken).ConfigureAwait(false);

        List<ConversationStateCountDto> conversationStates =
            await TryQueryConversationStatesAsync(connection, cancellationToken).ConfigureAwait(false);
        List<TransmissionQueueErrorDto> txErrors =
            await TryQueryTransmissionQueueErrorsAsync(connection, cancellationToken).ConfigureAwait(false);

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
                || qName.StartsWith("q_reply_", StringComparison.OrdinalIgnoreCase)
                || qName.EndsWith("_dlq", StringComparison.OrdinalIgnoreCase)
                || !qName.StartsWith("q_", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            queueServiceUris.TryGetValue(qName, out string? discoveredServiceUri);
            string inferredSlug = ExtractEndpointNameFromServiceOrQueue(qName, discoveredServiceUri, model.ServicePrefix);
            string dlqQueueName = $"{qName}_dlq";
            bool hasDlq = queueStats.TryGetValue(dlqQueueName, out (bool IsReceiveEnabled, long RowCount) dlqStat);
            endpointList.Add(new EndpointDiagnosticsDto(
                EndpointName: inferredSlug,
                QueueName: qName,
                ServiceUri: discoveredServiceUri ?? $"{model.ServicePrefix}/services/{inferredSlug}",
                DeadLetterQueueName: dlqQueueName,
                DeadLetterServiceUri: $"{model.ServicePrefix}/services/{inferredSlug}/dlq",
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
            ? "Unhealthy"
            : txErrors.Count > 0 ? "Degraded" : "Healthy";

        return new PipelineOverviewDto(
            ServiceInstanceId: _engine.ServiceInstanceId,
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
        int maxCount = 50,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        int clampedMax = Math.Clamp(maxCount, 1, 500);
        string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(validEndpoint);
        string dlqQueueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_{safeSuffix}_dlq");
        string qualifiedDlq = SqlIdentifierValidator.FormatSchemaQualifiedObject(_engine.CurrentModel.SchemaName, dlqQueueName);

        var items = new List<DeadLetterSummaryDto>();

        await using SqlConnection connection = await _engine.ConnectionFactory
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
            Value = _engine.CurrentModel.DlqMessageTypeUri,
        });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            Guid handle = reader.GetGuid(0);
            long seq = reader.GetInt64(1);
            string msgTypeName = reader.GetString(2);
            byte[] body = reader.IsDBNull(3) ? [] : reader.GetFieldValue<byte[]>(3);

            if (!string.Equals(msgTypeName, _engine.CurrentModel.DlqMessageTypeUri, StringComparison.Ordinal))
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
        int clampedMax = Math.Clamp(request.MaxCount, 1, 500);
        HashSet<Guid>? filterIds = request.MessageIds is { Count: > 0 } ? [.. request.MessageIds] : null;

        await _engine.InitializeAsync(cancellationToken).ConfigureAwait(false);
        TopologyModel model = _engine.CurrentModel;
        string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(validEndpoint);
        string dlqQueueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_{safeSuffix}_dlq");
        string targetServiceUri = _engine.ResolveTargetServiceUri(validEndpoint);
        EndpointTopologyModel endpointModel = new(
            validEndpoint,
            SqlIdentifierValidator.ValidateSqlObjectName($"q_{safeSuffix}"),
            targetServiceUri,
            dlqQueueName,
            SqlIdentifierValidator.ValidateServiceBrokerUri($"{model.ServicePrefix}/services/{validEndpoint}/dlq"),
            EnableNativePoisonMessageHandling: true);

        var replayedIds = new List<Guid>();
        int skippedUnparseable = 0;
        var preservedRawBodies = new List<ReadOnlyMemory<byte>>();
        DateTimeOffset now = _timeProvider.GetUtcNow();

        await using SqlConnection connection = await _engine.ConnectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        int scanned = 0;
        int maxScan = Math.Min(clampedMax * 4, 2_000);

        while (replayedIds.Count < clampedMax && scanned < maxScan)
        {
            IReadOnlyList<ReceivedBrokerMessage> batch = await _engine.Transport.ReceiveBatchAsync(
                connection,
                transaction,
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

            if (await _systemHandler.TryHandleAsync(connection, transaction, raw, cancellationToken: cancellationToken)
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

            await _engine.SendOnTransactionAsync(
                connection,
                transaction,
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
                connection,
                transaction,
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
        int clampedMax = Math.Clamp(request.MaxCount, 1, 5_000);
        string safeSuffix = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix(validEndpoint);
        string dlqQueueName = SqlIdentifierValidator.ValidateSqlObjectName($"q_{safeSuffix}_dlq");
        TopologyModel model = _engine.CurrentModel;

        int purged = 0;

        await using SqlConnection connection = await _engine.ConnectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        while (purged < clampedMax)
        {
            int take = Math.Min(64, clampedMax - purged);
            IReadOnlyList<ReceivedBrokerMessage> batch = await _engine.Transport.ReceiveBatchAsync(
                connection,
                transaction,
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
                if (!await _systemHandler.TryHandleAsync(connection, transaction, msg, cancellationToken: cancellationToken)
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
        _engine.Subscriptions.ListSubscriptionsAsync(_engine.CurrentModel.SchemaName, cancellationToken);

    /// <summary>Permanently retires a subscription row in <c>[sb].[Subscriptions]</c> (<c>FR-049</c>).</summary>
    public Task<bool> DeleteSubscriptionAsync(DeleteSubscriptionRequest request, CancellationToken cancellationToken = default)
    {
        EnsureWriteAllowed("subscription deletion");
        ArgumentNullException.ThrowIfNull(request);

        if (string.IsNullOrWhiteSpace(request.MessageType) || string.IsNullOrWhiteSpace(request.SubscriberService))
        {
            throw new ManagementOperationValidationException("Both messageType and subscriberService are required.");
        }

        return _engine.Subscriptions.DeleteSubscriptionAsync(
            _engine.CurrentModel.SchemaName,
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

        int maxDialogs = Math.Clamp(request.MaxDialogs, 1, 500);
        string servicePrefix = $"{_engine.CurrentModel.ServicePrefix}/";
        string dialogPoolTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            _engine.CurrentModel.SchemaName,
            TopologyModel.DialogPoolTableName);
        var staleHandles = new List<Guid>();

        await using SqlConnection connection = await _engine.ConnectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        await using (var selectCmd = new SqlCommand(
            $"""
            SELECT TOP (@maxDialogs) ce.conversation_handle
            FROM sys.conversation_endpoints AS ce
            LEFT JOIN {dialogPoolTable} AS dp ON dp.[ConversationHandle] = ce.conversation_handle
            WHERE LEFT(ce.far_service, LEN(@servicePrefix)) = @servicePrefix
              AND ce.state IN ('ER', 'DI', 'DO')
              AND (
                  (dp.[ConversationHandle] IS NOT NULL AND dp.[CreatedAtUtc] < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                  OR (dp.[ConversationHandle] IS NULL AND (
                      (ce.security_timestamp > CAST('1900-01-02' AS DATETIME) AND ce.security_timestamp < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                      OR ce.lifetime < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                      OR (CASE WHEN ce.lifetime > DATEADD(YEAR, 50, SYSUTCDATETIME()) THEN DATEADD(SECOND, -2147483647, ce.lifetime) ELSE CAST('9999-12-31' AS DATETIME) END) < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                  ))
              );
            """,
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

        foreach (Guid handle in cleanedHandles)
        {
            await _engine.DialogPool
                .InvalidateHandleAsync(_engine.CurrentModel.SchemaName, handle, connection, transaction, cancellationToken)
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
                ? "[REDACTED]"
                : SensitiveDataRedactor.ScrubSecrets(kvp.Value);
        }

        return sanitized;
    }

    private static bool IsSensitiveHeaderKey(string key) =>
        string.Equals(key, "authorization", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, "proxy-authorization", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, "cookie", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, "set-cookie", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, "x-api-key", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, "api-key", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, "x-auth-token", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, "x-access-token", StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, ServiceBrokerHeaders.FaultStackTrace, StringComparison.OrdinalIgnoreCase)
        || key.Contains("secret", StringComparison.OrdinalIgnoreCase)
        || key.Contains("password", StringComparison.OrdinalIgnoreCase)
        || key.Contains("token", StringComparison.OrdinalIgnoreCase);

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
            return await _engine.Subscriptions.ListSubscriptionsAsync(schemaName, ct).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number is 208 or 229)
        {
            return [];
        }
    }

    private static async Task<bool> QueryIsBrokerEnabledAsync(SqlConnection connection, CancellationToken ct)
    {
        await using var cmd = new SqlCommand(
            "SELECT CAST(is_broker_enabled AS BIT) FROM sys.databases WHERE database_id = DB_ID();",
            connection);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is bool enabled && enabled;
    }

    private static async Task<Dictionary<string, (bool IsReceiveEnabled, long RowCount)>> QueryQueueStatsAsync(
        SqlConnection connection,
        string schemaName,
        CancellationToken ct)
    {
        var result = new Dictionary<string, (bool, long)>(StringComparer.OrdinalIgnoreCase);
        try
        {
            await using var cmd = new SqlCommand(
                """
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
                """,
                connection);
            cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, 128) { Value = schemaName });

            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                result[reader.GetString(0)] = (reader.GetBoolean(1), reader.GetInt64(2));
            }
        }
        catch (SqlException ex) when (ex.Number is 297 or 300 or 229)
        {
            // Fallback without partition row counts if VIEW DATABASE STATE is denied
            await using var fallbackCmd = new SqlCommand(
                """
                SELECT q.name, CAST(q.is_receive_enabled AS BIT)
                FROM sys.service_queues AS q
                INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
                WHERE s.name = @schemaName AND q.is_ms_shipped = 0;
                """,
                connection);
            fallbackCmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, 128) { Value = schemaName });
            await using SqlDataReader reader = await fallbackCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                result[reader.GetString(0)] = (reader.GetBoolean(1), 0L);
            }
        }

        return result;
    }

    internal static string ExtractEndpointNameFromServiceOrQueue(
        string queueName,
        string? serviceUri,
        string servicePrefix)
    {
        string servicesPrefix = $"{servicePrefix.TrimEnd('/')}/services/";
        if (!string.IsNullOrWhiteSpace(serviceUri)
            && serviceUri.StartsWith(servicesPrefix, StringComparison.OrdinalIgnoreCase))
        {
            string segment = serviceUri[servicesPrefix.Length..];
            if (segment.EndsWith("/dlq", StringComparison.OrdinalIgnoreCase))
            {
                segment = segment[..^4];
            }

            if (!string.IsNullOrWhiteSpace(segment))
            {
                return segment;
            }
        }

        return queueName.StartsWith("q_", StringComparison.OrdinalIgnoreCase)
            ? queueName[2..]
            : queueName;
    }

    private static async Task<Dictionary<string, string>> QueryQueueServiceUrisAsync(
        SqlConnection connection,
        string schemaName,
        CancellationToken ct)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await using var cmd = new SqlCommand(
            """
            SELECT q.name, svc.name
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
            INNER JOIN sys.services AS svc ON svc.service_queue_id = q.object_id
            WHERE s.name = @schemaName
              AND q.is_ms_shipped = 0;
            """,
            connection);
        cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, 128) { Value = schemaName });

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            string queueName = reader.GetString(0);
            string serviceName = reader.GetString(1);
            if (!serviceName.EndsWith("/dlq", StringComparison.OrdinalIgnoreCase) || !result.ContainsKey(queueName))
            {
                result[queueName] = serviceName;
            }
        }

        return result;
    }

    private static async Task<List<ConversationStateCountDto>> TryQueryConversationStatesAsync(SqlConnection connection, CancellationToken ct)
    {
        var states = new List<ConversationStateCountDto>();
        try
        {
            await using var cmd = new SqlCommand(
                """
                SELECT state, state_desc, COUNT_BIG(*) AS Cnt
                FROM sys.conversation_endpoints
                GROUP BY state, state_desc
                ORDER BY state ASC;
                """,
                connection);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                states.Add(new ConversationStateCountDto(reader.GetString(0), reader.GetString(1), reader.GetInt64(2)));
            }
        }
        catch (SqlException ex) when (ex.Number is 297 or 300 or 229)
        {
            // Gracefully degrade if VIEW DATABASE STATE is denied (SPEC-10 §2.2)
        }

        return states;
    }

    private static async Task<List<TransmissionQueueErrorDto>> TryQueryTransmissionQueueErrorsAsync(SqlConnection connection, CancellationToken ct)
    {
        var errors = new List<TransmissionQueueErrorDto>();
        try
        {
            await using var cmd = new SqlCommand(
                """
                SELECT TOP (50)
                    conversation_handle,
                    to_service_name,
                    message_type_name,
                    enqueue_time,
                    transmission_status
                FROM sys.transmission_queue
                WHERE transmission_status IS NOT NULL
                  AND LEN(transmission_status) > 0
                ORDER BY enqueue_time DESC;
                """,
                connection);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                errors.Add(new TransmissionQueueErrorDto(
                    ConversationHandle: reader.GetGuid(0),
                    ToServiceName: reader.GetString(1),
                    MessageTypeName: reader.GetString(2),
                    EnqueueTimeUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)),
                    TransmissionStatus: SensitiveDataRedactor.ScrubSecrets(reader.GetString(4))));
            }
        }
        catch (SqlException ex) when (ex.Number is 297 or 300 or 229)
        {
            // Gracefully degrade if VIEW DATABASE STATE is denied
        }

        return errors;
    }

    [LoggerMessage(
        EventId = 1012,
        EventName = "PayloadInspectionEnabledWarning",
        Level = LogLevel.Warning,
        Message = "ManagementOptions.EnablePayloadInspection is enabled in environment '{EnvironmentName}'; raw message payloads will be exposed on the unauthenticated Management API and WebUI (NFR-011).")]
    private static partial void LogPayloadInspectionEnabledWarning(ILogger logger, string environmentName);

    [LoggerMessage(
        EventId = 1013,
        EventName = "AdministrativeDialogCleanupExecuted",
        Level = LogLevel.Warning,
        Message = "Administrative END CONVERSATION WITH CLEANUP terminated {CleanedUpCount} orphaned dialog(s) older than {OlderThanMinutes} minute(s).")]
    private static partial void LogAdministrativeDialogCleanup(ILogger logger, int cleanedUpCount, int olderThanMinutes);
}
