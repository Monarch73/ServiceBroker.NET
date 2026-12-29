using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Core server-side Service Broker engine inside <c>ServiceBroker.Net.Service</c> coordinating
/// topology readiness/registration, connection pool guardrails, pooled dialog management, and point-to-point SQL <c>SEND</c>.
/// </summary>
public sealed partial class BrokerEngine : ITopologyStateProvider, IBrokerMessageDispatcher, ICanonicalTransactionDispatcher, IDisposable
{
    private const int MaxServiceInstanceIdLength = 48;
    private const int MaxDeadlockRetries = 3;

    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly TopologyProvisioner _provisioner;
    private readonly IDialogPool _dialogPool;
    private readonly MulticastPublishEndpoint _multicastPublish;
    private readonly SqlServerTransportOptions _options;
    private readonly SemaphoreSlim _topologyGate = new(1, 1);
    private readonly ConcurrentDictionary<string, EndpointTopologyDefinition> _registeredEndpoints = new(StringComparer.OrdinalIgnoreCase);
    private readonly ILogger<BrokerEngine>? _logger;
    private readonly EndpointRoutingResolver? _routingResolver;
    private readonly TimeProvider _timeProvider;
    private TopologyModel _currentModel;
    private volatile bool _initialized;

    /// <summary>
    /// Initializes a new instance of the <see cref="BrokerEngine"/> class.
    /// </summary>
    public BrokerEngine(
        ISqlConnectionFactory connectionFactory,
        IBrokerTransactionFactory transactionFactory,
        TopologyProvisioner provisioner,
        IDialogPool dialogPool,
        MulticastPublishEndpoint multicastPublish,
        IOptions<SqlServerTransportOptions> options,
        ILogger<BrokerEngine>? logger = null,
        EndpointRoutingResolver? routingResolver = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(provisioner);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(multicastPublish);
        ArgumentNullException.ThrowIfNull(options);

        _connectionFactory = connectionFactory;
        _transactionFactory = transactionFactory;
        _provisioner = provisioner;
        _dialogPool = dialogPool;
        _multicastPublish = multicastPublish;
        _options = options.Value;
        _logger = logger;
        _routingResolver = routingResolver;
        _timeProvider = timeProvider ?? TimeProvider.System;

        foreach (EndpointTopologyDefinition ep in _options.Endpoints)
        {
            _registeredEndpoints[ep.EndpointName] = ep;
        }

        _currentModel = TopologyModel.Build(_options.ToTopologyOptions());
        string rawId = $"{Environment.MachineName}-{Guid.NewGuid():N}";
        ServiceInstanceId = rawId[..Math.Min(MaxServiceInstanceIdLength, rawId.Length)];
    }

    /// <summary>Gets the unique identifier for this <c>ServiceBroker.Net.Service</c> replica.</summary>
    public string ServiceInstanceId { get; }

    /// <summary>Gets the current validated immutable <see cref="ITopologyModel"/>.</summary>
    public ITopologyModel CurrentModel => _currentModel;

    /// <summary>Gets whether startup topology initialization and broker GUID capture have completed.</summary>
    public bool IsInitialized => _initialized;

    /// <summary>
    /// Ensures startup topology readiness, provisioning/validation, and initial broker GUID capture have completed.
    /// </summary>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        if (_initialized)
        {
            return;
        }

        if (!SqlQueueReceiveLoop.IsCurrentFlowStartupCoordinator && SqlQueueReceiveLoop.IsStartupWaitingForSql(this))
        {
            throw new BrokerUnavailableException(SqlTransientErrorDetector.SqlUnavailableClientMessage);
        }

        await _topologyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_initialized)
            {
                return;
            }

            if (!SqlQueueReceiveLoop.IsCurrentFlowStartupCoordinator && SqlQueueReceiveLoop.IsStartupWaitingForSql(this))
            {
                throw new BrokerUnavailableException(SqlTransientErrorDetector.SqlUnavailableClientMessage);
            }

            TopologyOptions topoOptions = _options.ToTopologyOptions(_registeredEndpoints.Values);
            TopologyModel model = TopologyModel.Build(topoOptions);
            await _provisioner.ProvisionAsync(model, topoOptions, cancellationToken).ConfigureAwait(false);
            await _dialogPool.CaptureServiceBrokerGuidAsync(cancellationToken).ConfigureAwait(false);
            await _dialogPool.PurgeCrossDatabaseDialogsAsync(model, cancellationToken).ConfigureAwait(false);
            _currentModel = model;
            _initialized = true;
            SqlQueueReceiveLoop.NotifyTopologyInitialized(this);

            if (_logger is not null)
            {
                if (_options.LogMessagePayloads && _logger.IsEnabled(LogLevel.Warning))
                {
                    string sqlTarget = _connectionFactory.DescribeTarget();
                    LogPayloadLoggingEnabledWarning(_logger, sqlTarget);
                }

                if (_logger.IsEnabled(LogLevel.Information))
                {
                    string sqlTarget = _connectionFactory.DescribeTarget();
                    LogBrokerStarted(
                        _logger,
                        ServiceInstanceId,
                        sqlTarget,
                        model.Endpoints.Count,
                        _options.MaxTotalSqlReceiveWorkers);
                }
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            SqlQueueReceiveLoop.RecordStartupAttemptFailureIfActive(this, ex);
            throw;
        }
        finally
        {
            _topologyGate.Release();
        }
    }

    /// <summary>
    /// Validates and registers a receive endpoint (provisioning or validating it according to <see cref="SqlServerTransportOptions.ProvisioningMode"/>).
    /// </summary>
    public async Task<EndpointTopologyModel> RegisterEndpointAsync(
        string endpointName,
        bool enableNativePoisonHandling = false,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        await InitializeAsync(cancellationToken).ConfigureAwait(false);

        EndpointTopologyModel? existing = FindEndpoint(_currentModel, validEndpoint);
        if (existing is not null)
        {
            return existing;
        }

        await _topologyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            existing = FindEndpoint(_currentModel, validEndpoint);
            if (existing is not null)
            {
                return existing;
            }

            string? deadLetterEndpoint = _routingResolver?.Resolve(validEndpoint)?.DeadLetterEndpoint;
            var candidateDef = new EndpointTopologyDefinition(validEndpoint, enableNativePoisonHandling, deadLetterEndpoint);
            var candidateEndpoints = new List<EndpointTopologyDefinition>(_registeredEndpoints.Count + 1);
            foreach (EndpointTopologyDefinition def in _registeredEndpoints.Values)
            {
                candidateEndpoints.Add(def);
            }

            candidateEndpoints.Add(candidateDef);
            TopologyOptions topoOptions = _options.ToTopologyOptions(candidateEndpoints);
            TopologyModel updatedModel = TopologyModel.Build(topoOptions);
            await _provisioner.ProvisionAsync(updatedModel, topoOptions, cancellationToken).ConfigureAwait(false);
            _registeredEndpoints[validEndpoint] = candidateDef;
            _currentModel = updatedModel;

            return FindEndpoint(updatedModel, validEndpoint)
                ?? throw new ServiceBrokerConfigurationException($"Endpoint '{validEndpoint}' was not present after provisioning.");
        }
        finally
        {
            _topologyGate.Release();
        }
    }

    /// <summary>
    /// Resolves a target endpoint's SQL Service Broker service URI (validating the endpoint slug).
    /// </summary>
    public string ResolveTargetServiceUri(string endpointName) =>
        TopologyModel.FormatEndpointServiceUri(_currentModel.ServicePrefix, endpointName);

    /// <summary>
    /// Attempts to extract the logical endpoint name from a SQL Service Broker service URI.
    /// </summary>
    public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
        TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);

    /// <summary>
    /// Sends a serialized canonical JSON envelope point-to-point to <paramref name="endpointName"/> inside a committed SQL transaction,
    /// routing deterministically by <paramref name="partitionKey"/> when provided or round-robin across pooled dialogs otherwise.
    /// </summary>
    public async Task SendAsync(
        string endpointName,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
    {
        await InitializeAsync(cancellationToken).ConfigureAwait(false);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        string targetServiceUri = ResolveTargetServiceUri(endpointName);

        await ExecuteTransactionalWithDeadlockRetryAsync(
            async (transaction, ct) =>
            {
                await SendOnTransactionAsync(transaction, targetServiceUri, envelopeUtf8Bytes, partitionKey, ct)
                    .ConfigureAwait(false);
                return 0;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a native SQL Service Broker <c>SEND</c> on an already-open caller/receive <see cref="IBrokerTransactionContext"/>
    /// using <see cref="IDialogPool"/> with transparent broken-handle and <c>NEW_BROKER</c> recovery.
    /// </summary>
    public Task SendOnTransactionAsync(
        IBrokerTransactionContext transaction,
        string targetServiceUri,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        TopologyModel model = _currentModel;
        int slotIndex = _dialogPool.SelectSlot(partitionKey, targetServiceUri);
        return _dialogPool.SendWithRecoveryAsync(
            model,
            transaction,
            targetServiceUri,
            slotIndex,
            model.EnvelopeMessageTypeUri,
            envelopeUtf8Bytes,
            cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Publishes a serialized canonical JSON event envelope to all subscribed endpoints using native SQL multicast <c>SEND</c>
    /// inside a committed SQL transaction (<c>FR-025</c>, <c>FR-027</c>, <c>FR-028</c>).
    /// </summary>
    /// <returns>The dispatch outcome.</returns>
    public async Task<PublishDispatchResult> PublishAsync(
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        MessageEnvelope? parsedEnvelope = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageTypes);
        await InitializeAsync(cancellationToken).ConfigureAwait(false);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        return await ExecuteTransactionalWithDeadlockRetryAsync(
            (transaction, ct) => _multicastPublish.PublishOnTransactionAsync(
                _currentModel,
                transaction,
                messageTypes,
                envelopeUtf8Bytes,
                partitionKey,
                parsedEnvelope,
                ct),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a native SQL Service Broker multicast <c>SEND</c> on an already-open caller/receive <see cref="IBrokerTransactionContext"/>.
    /// </summary>
    public Task<PublishDispatchResult> PublishOnTransactionAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        MessageEnvelope? parsedEnvelope = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(messageTypes);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        return _multicastPublish.PublishOnTransactionAsync(
            _currentModel,
            transaction,
            messageTypes,
            envelopeUtf8Bytes,
            partitionKey,
            parsedEnvelope,
            cancellationToken);
    }

    /// <summary>
    /// Atomically sends a batch of serialized canonical JSON envelopes inside a single ACID SQL Server transaction (<c>FR-047</c>).
    /// Either every message in the batch commits together, or zero messages commit on failure.
    /// </summary>
    public async Task SendBatchAsync(
        IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await InitializeAsync(cancellationToken).ConfigureAwait(false);
        long totalPayloadLength = 0;
        foreach ((_, ReadOnlyMemory<byte> envelopeUtf8Bytes, _) in messages)
        {
            EnforcePayloadSize(envelopeUtf8Bytes.Length);
            totalPayloadLength += envelopeUtf8Bytes.Length;
        }

        EnforceBatchPayloadSize(totalPayloadLength);

        var builder = new CanonicalSendBatchBuilder();
        TopologyModel model = _currentModel;
        for (int i = 0; i < messages.Count; i++)
        {
            (string endpointName, ReadOnlyMemory<byte> payload, string? partitionKey) = messages[i];
            string targetServiceUri = ResolveTargetServiceUri(endpointName);
            int slotIndex = builder.SelectSlot(_dialogPool, targetServiceUri, partitionKey);
            builder.AddSend(targetServiceUri, slotIndex, model.EnvelopeMessageTypeUri, payload);
        }

        // Canonical lock ordering prevents AB-BA SQL conversation deadlocks while preserving per-slot FIFO order.
        CanonicalExecutionStep[] steps = builder.BuildExecutionPlan();

        await ExecuteTransactionalWithDeadlockRetryAsync(
            async (transaction, ct) =>
            {
                await ExecuteCanonicalPlanCoreAsync(transaction, steps, onExecutingOwner: null, ct).ConfigureAwait(false);
                return 0;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Atomically publishes a batch of serialized canonical JSON event envelopes inside a single ACID SQL Server transaction (<c>FR-047</c>).
    /// Either every event in the batch commits together, or zero events commit on failure.
    /// </summary>
    public async Task PublishBatchAsync(
        IReadOnlyList<PublishBatchItem> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await InitializeAsync(cancellationToken).ConfigureAwait(false);
        long totalPayloadLength = 0;
        foreach (PublishBatchItem item in messages)
        {
            EnforcePayloadSize(item.EnvelopeUtf8Bytes.Length);
            totalPayloadLength += item.EnvelopeUtf8Bytes.Length;
        }

        EnforceBatchPayloadSize(totalPayloadLength);

        if (messages.Count == 1)
        {
            PublishBatchItem single = messages[0];
            await ExecuteTransactionalWithDeadlockRetryAsync(
                (transaction, ct) => PublishOnTransactionAsync(
                    transaction,
                    single.MessageTypes,
                    single.EnvelopeUtf8Bytes,
                    single.PartitionKey,
                    single.ParsedEnvelope,
                    ct),
                cancellationToken).ConfigureAwait(false);
            return;
        }

        CanonicalSendBatchBuilder committedBuilder = await ExecuteTransactionalWithDeadlockRetryAsync(
            async (transaction, ct) =>
            {
                var builder = new CanonicalSendBatchBuilder();
                foreach (PublishBatchItem item in messages)
                {
                    await _multicastPublish.PlanPublishOnTransactionAsync(
                        _currentModel,
                        transaction,
                        builder,
                        item.MessageTypes,
                        item.EnvelopeUtf8Bytes,
                        item.PartitionKey,
                        item.ParsedEnvelope,
                        ownerMessage: null,
                        ct).ConfigureAwait(false);
                }

                CanonicalExecutionStep[] steps = builder.BuildExecutionPlan();
                await ExecuteCanonicalPlanCoreAsync(transaction, steps, onExecutingOwner: null, ct).ConfigureAwait(false);
                return builder;
            },
            cancellationToken).ConfigureAwait(false);

        committedBuilder.InvokePostCommitCallbacks();
    }

    /// <inheritdoc />
    void ICanonicalTransactionDispatcher.PlanSend(
        CanonicalSendBatchBuilder builder,
        string targetServiceUri,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey,
        ReceivedBrokerMessage? ownerMessage)
    {
        ArgumentNullException.ThrowIfNull(builder);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        int slotIndex = builder.SelectSlot(_dialogPool, targetServiceUri, partitionKey);
        builder.AddSend(targetServiceUri, slotIndex, _currentModel.EnvelopeMessageTypeUri, envelopeUtf8Bytes, ownerMessage: ownerMessage);
    }

    /// <inheritdoc />
    Task ICanonicalTransactionDispatcher.PlanPublishOnTransactionAsync(
        CanonicalSendBatchBuilder builder,
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey,
        MessageEnvelope? parsedEnvelope,
        ReceivedBrokerMessage? ownerMessage,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(messageTypes);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        return _multicastPublish.PlanPublishOnTransactionAsync(
            _currentModel,
            transaction,
            builder,
            messageTypes,
            envelopeUtf8Bytes,
            partitionKey,
            parsedEnvelope,
            ownerMessage,
            cancellationToken);
    }

    /// <inheritdoc />
    Task ICanonicalTransactionDispatcher.ExecuteCanonicalPlanAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<CanonicalExecutionStep> steps,
        Action<ReceivedBrokerMessage?>? onExecutingOwner,
        CancellationToken cancellationToken) =>
        ExecuteCanonicalPlanCoreAsync(transaction, steps, onExecutingOwner, cancellationToken);

    private async Task ExecuteCanonicalPlanCoreAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<CanonicalExecutionStep> steps,
        Action<ReceivedBrokerMessage?>? onExecutingOwner,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(steps);

        TopologyModel model = _currentModel;
        HashSet<string>? missingInThisTransaction = await _multicastPublish
            .LockDialogsAsync(model, transaction, steps, onExecutingOwner, cancellationToken)
            .ConfigureAwait(false);

        for (int i = 0; i < steps.Count; i++)
        {
            CanonicalExecutionStep step = steps[i];
            onExecutingOwner?.Invoke(step.OwnerMessage);

            if (step.Targets.Length > 1)
            {
                int delivered = await _multicastPublish
                    .SendPlannedMulticastAsync(model, transaction, step.Targets, missingInThisTransaction, cancellationToken)
                    .ConfigureAwait(false);
                if (delivered == 0 && step.OnAllTargetsMissingAsync is not null)
                {
                    await step.OnAllTargetsMissingAsync(transaction, cancellationToken).ConfigureAwait(false);
                }
            }
            else if (step.Targets.Length == 1)
            {
                CanonicalDialogSend item = step.Targets[0];
                if (missingInThisTransaction is not null && missingInThisTransaction.Contains(item.TargetServiceUri))
                {
                    if (item.FallbackTargetServiceUri is { } fallbackUri)
                    {
                        await _dialogPool.SendWithRecoveryAsync(
                            model,
                            transaction,
                            fallbackUri,
                            item.SlotIndex,
                            item.MessageTypeUri,
                            item.PayloadBytes,
                            contractUri: item.ContractUri,
                            cancellationToken: cancellationToken).ConfigureAwait(false);
                        item.OnSent?.Invoke();
                    }
                    else if (item.SkipIfEndpointNotFound)
                    {
                        if (step.OnAllTargetsMissingAsync is not null)
                        {
                            await step.OnAllTargetsMissingAsync(transaction, cancellationToken).ConfigureAwait(false);
                        }
                    }
                    else
                    {
                        string endpointName = TopologyModel.TryExtractEndpointSlugFromServiceUri(item.TargetServiceUri, out string? slug)
                            ? slug
                            : item.TargetServiceUri;
                        throw new EndpointNotFoundException(endpointName, item.TargetServiceUri);
                    }
                }
                else
                {
                    try
                    {
                        await _dialogPool.SendWithRecoveryAsync(
                            model,
                            transaction,
                            item.TargetServiceUri,
                            item.SlotIndex,
                            item.MessageTypeUri,
                            item.PayloadBytes,
                            contractUri: item.ContractUri,
                            cancellationToken: cancellationToken).ConfigureAwait(false);
                        item.OnSent?.Invoke();
                    }
                    catch (EndpointNotFoundException ex) when (item.FallbackTargetServiceUri is { } fallbackUri)
                    {
                        item.OnFallbackUsed?.Invoke(ex);
                        await _dialogPool.SendWithRecoveryAsync(
                            model,
                            transaction,
                            fallbackUri,
                            item.SlotIndex,
                            item.MessageTypeUri,
                            item.PayloadBytes,
                            contractUri: item.ContractUri,
                            cancellationToken: cancellationToken).ConfigureAwait(false);
                        item.OnSent?.Invoke();
                    }
                    catch (EndpointNotFoundException ex) when (item.SkipIfEndpointNotFound)
                    {
                        item.OnSkippedMissingEndpoint?.Invoke(ex);
                        if (step.OnAllTargetsMissingAsync is not null)
                        {
                            await step.OnAllTargetsMissingAsync(transaction, cancellationToken).ConfigureAwait(false);
                        }
                    }
                }
            }

            step.OnCompleted?.Invoke();
        }
    }

    private async Task<TResult> ExecuteTransactionalWithDeadlockRetryAsync<TResult>(
        Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> actionAsync,
        CancellationToken cancellationToken)
    {
        for (int attempt = 0; ; attempt++)
        {
            await using IBrokerTransactionContext transaction = await _transactionFactory
                .BeginTransactionAsync(cancellationToken)
                .ConfigureAwait(false);

            try
            {
                TResult result = await actionAsync(transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return result;
            }
            catch (Exception ex)
            {
                await transaction.SafeRollbackAsync().ConfigureAwait(false);

                if (attempt < MaxDeadlockRetries
                    && SqlTransientErrorDetector.IsDeadlock(ex)
                    && !cancellationToken.IsCancellationRequested)
                {
                    TimeSpan delay = SqlTransientErrorDetector.ComputeBackoffDelay(
                        attempt,
                        _options.SqlReconnectMinDelay,
                        _options.SqlReconnectMaxDelay,
                        isDeadlock: true);
                    await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                throw;
            }
        }
    }

    private void EnforcePayloadSize(int length)
    {
        if (length > _options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(length, _options.MaxMessageSizeBytes);
        }
    }

    private void EnforceBatchPayloadSize(long totalLength)
    {
        if (totalLength > _options.MaxBatchPayloadBytes)
        {
            int clamped = totalLength > int.MaxValue ? int.MaxValue : (int)totalLength;
            throw new MessageTooLargeException(clamped, _options.MaxBatchPayloadBytes);
        }
    }

    private static EndpointTopologyModel? FindEndpoint(TopologyModel model, string endpointName) =>
        model.Endpoints.FirstOrDefault(e => string.Equals(e.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// Releases synchronization primitives held by this broker engine instance.
    /// </summary>
    public void Dispose()
    {
        _topologyGate.Dispose();
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.BusStarted,
        EventName = "BusStarted",
        Level = LogLevel.Information,
        Message = "ServiceBroker.Net.Service instance '{ServiceInstanceId}' initialized against SQL target '{SqlTarget}' with {EndpointCount} configured endpoint(s) and max {MaxSqlWorkers} SQL receive worker(s).")]
    private static partial void LogBrokerStarted(ILogger logger, string serviceInstanceId, string sqlTarget, int endpointCount, int maxSqlWorkers);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.PayloadLoggingEnabledWarning,
        EventName = "PayloadLoggingEnabledWarning",
        Level = LogLevel.Warning,
        Message = "ServiceBroker.Net.Service targeting '{SqlTarget}' has LogMessagePayloads enabled; disable this diagnostic option in production to prevent sensitive data leakage (NFR-011).")]
    private static partial void LogPayloadLoggingEnabledWarning(ILogger logger, string sqlTarget);
}
