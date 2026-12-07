using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Core server-side Service Broker engine inside <c>ServiceBroker.Net.Service</c> coordinating
/// topology readiness/registration, connection pool guardrails, pooled dialog management, and point-to-point SQL <c>SEND</c>.
/// </summary>
public sealed partial class BrokerEngine : IDisposable
{
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly TopologyProvisioner _provisioner;
    private readonly DialogPoolManager _dialogPool;
    private readonly SubscriptionRegistry _subscriptionRegistry;
    private readonly MulticastPublishEndpoint _multicastPublish;
    private readonly SqlServerTransportOptions _options;
    private readonly SemaphoreSlim _topologyGate = new(1, 1);
    private readonly ConcurrentDictionary<string, EndpointTopologyDefinition> _registeredEndpoints = new(StringComparer.OrdinalIgnoreCase);
    private readonly ILogger<BrokerEngine>? _logger;
    private TopologyModel _currentModel;
    private volatile bool _initialized;

    /// <summary>
    /// Initializes a new instance of the <see cref="BrokerEngine"/> class.
    /// </summary>
    public BrokerEngine(
        ISqlConnectionFactory connectionFactory,
        IServiceBrokerTransport transport,
        TopologyProvisioner provisioner,
        DialogPoolManager dialogPool,
        SubscriptionRegistry subscriptionRegistry,
        MulticastPublishEndpoint multicastPublish,
        IOptions<SqlServerTransportOptions> options,
        ILogger<BrokerEngine>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(provisioner);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(multicastPublish);
        ArgumentNullException.ThrowIfNull(options);

        _connectionFactory = connectionFactory;
        _transport = transport;
        _provisioner = provisioner;
        _dialogPool = dialogPool;
        _subscriptionRegistry = subscriptionRegistry;
        _multicastPublish = multicastPublish;
        _options = options.Value;
        _logger = logger;

        foreach (EndpointTopologyDefinition ep in _options.Endpoints)
        {
            _registeredEndpoints[ep.EndpointName] = ep;
        }

        _currentModel = TopologyModel.Build(_options.ToTopologyOptions());
        ServiceInstanceId = $"{Environment.MachineName}-{Guid.NewGuid():N}"[..Math.Min(48, Environment.MachineName.Length + 33)];
    }

    /// <summary>Gets the unique identifier for this <c>ServiceBroker.Net.Service</c> replica.</summary>
    public string ServiceInstanceId { get; }

    /// <summary>Gets the current validated immutable <see cref="TopologyModel"/>.</summary>
    public TopologyModel CurrentModel => _currentModel;

    /// <summary>Gets the configured <see cref="SqlServerTransportOptions"/>.</summary>
    public SqlServerTransportOptions Options => _options;

    /// <summary>Gets the configured <see cref="ISqlConnectionFactory"/>.</summary>
    public ISqlConnectionFactory ConnectionFactory => _connectionFactory;

    /// <summary>Gets the low-level <see cref="IServiceBrokerTransport"/>.</summary>
    public IServiceBrokerTransport Transport => _transport;

    /// <summary>Gets the persistent pooled dialog manager.</summary>
    public DialogPoolManager DialogPool => _dialogPool;

    /// <summary>Gets the durable Publish/Subscribe registry.</summary>
    public SubscriptionRegistry Subscriptions => _subscriptionRegistry;

    /// <summary>Gets the native SQL multicast publish engine.</summary>
    public MulticastPublishEndpoint MulticastPublish => _multicastPublish;

    /// <summary>
    /// Ensures connection pool guardrails, startup topology readiness, provisioning/validation, and initial broker GUID capture have completed.
    /// </summary>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        if (_initialized)
        {
            return;
        }

        await _topologyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_initialized)
            {
                return;
            }

            ConnectionPoolGuard.Validate(_options, _logger);

            TopologyOptions topoOptions = _options.ToTopologyOptions(_registeredEndpoints.Values);
            TopologyModel model = TopologyModel.Build(topoOptions);
            await _provisioner.ProvisionAsync(model, topoOptions, cancellationToken).ConfigureAwait(false);
            await _dialogPool.CaptureServiceBrokerGuidAsync(cancellationToken).ConfigureAwait(false);
            _currentModel = model;
            _initialized = true;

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
        bool enableNativePoisonHandling = true,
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

            var candidateDef = new EndpointTopologyDefinition(validEndpoint, enableNativePoisonHandling);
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
    public string ResolveTargetServiceUri(string endpointName)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        return SqlIdentifierValidator.ValidateServiceBrokerUri($"{_currentModel.ServicePrefix}/services/{validEndpoint}");
    }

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

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        await SendOnTransactionAsync(connection, transaction, targetServiceUri, envelopeUtf8Bytes, partitionKey, cancellationToken)
            .ConfigureAwait(false);

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a native SQL Service Broker <c>SEND</c> on an already-open caller/receive <see cref="SqlTransaction"/>
    /// using <see cref="DialogPoolManager"/> with transparent broken-handle and <c>NEW_BROKER</c> recovery.
    /// </summary>
    public async Task SendOnTransactionAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string targetServiceUri,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        TopologyModel model = _currentModel;
        int slotIndex = _dialogPool.SelectSlot(partitionKey, targetServiceUri);
        DialogPoolManager.CachedDialogSlot slot = await _dialogPool
            .AcquireSlotAsync(model, targetServiceUri, slotIndex, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            await _transport
                .SendAsync(connection, transaction, slot.ConversationHandle, model.EnvelopeMessageTypeUri, envelopeUtf8Bytes, cancellationToken)
                .ConfigureAwait(false);

            slot.IncrementMessageCount();
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            DialogPoolManager.CachedDialogSlot replacement = await _dialogPool
                .RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, slot.ConversationHandle, cancellationToken)
                .ConfigureAwait(false);

            await _transport
                .SendAsync(connection, transaction, replacement.ConversationHandle, model.EnvelopeMessageTypeUri, envelopeUtf8Bytes, cancellationToken)
                .ConfigureAwait(false);

            replacement.IncrementMessageCount();
        }
    }

    /// <summary>
    /// Publishes a serialized canonical JSON event envelope to all subscribed endpoints using native SQL multicast <c>SEND</c>
    /// inside a committed SQL transaction (<c>FR-025</c>, <c>FR-027</c>, <c>FR-028</c>).
    /// </summary>
    /// <returns>The number of unique subscriber endpoints delivered to.</returns>
    public async Task<int> PublishAsync(
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageTypes);
        await InitializeAsync(cancellationToken).ConfigureAwait(false);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        int count = await PublishOnTransactionAsync(
            connection,
            transaction,
            messageTypes,
            envelopeUtf8Bytes,
            partitionKey,
            cancellationToken).ConfigureAwait(false);

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return count;
    }

    /// <summary>
    /// Executes a native SQL Service Broker multicast <c>SEND</c> on an already-open caller/receive <see cref="SqlTransaction"/>.
    /// </summary>
    public Task<int> PublishOnTransactionAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(messageTypes);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        return _multicastPublish.PublishOnTransactionAsync(
            _currentModel,
            connection,
            transaction,
            messageTypes,
            envelopeUtf8Bytes,
            partitionKey,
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
        EnforceBatchPayloadSize(messages.Sum(static m => (long)m.EnvelopeUtf8Bytes.Length));

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            foreach ((string endpointName, ReadOnlyMemory<byte> body, string? partitionKey) in messages)
            {
                string targetServiceUri = ResolveTargetServiceUri(endpointName);
                await SendOnTransactionAsync(connection, transaction, targetServiceUri, body, partitionKey, cancellationToken)
                    .ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (InvalidOperationException)
            {
                // Already rolled back.
            }

            throw;
        }
    }

    /// <summary>
    /// Atomically publishes a batch of serialized canonical JSON event envelopes inside a single ACID SQL Server transaction (<c>FR-047</c>).
    /// Either every event in the batch commits together, or zero events commit on failure.
    /// </summary>
    public async Task PublishBatchAsync(
        IReadOnlyList<(IReadOnlyList<string> MessageTypes, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        await InitializeAsync(cancellationToken).ConfigureAwait(false);
        EnforceBatchPayloadSize(messages.Sum(static m => (long)m.EnvelopeUtf8Bytes.Length));

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        try
        {
            foreach ((IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> body, string? partitionKey) in messages)
            {
                await PublishOnTransactionAsync(connection, transaction, messageTypes, body, partitionKey, cancellationToken)
                    .ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (InvalidOperationException)
            {
                // Already rolled back.
            }

            throw;
        }
    }

    /// <summary>
    /// Invalidates a closed or errored conversation handle from <see cref="DialogPoolManager"/> and <c>[sb].[DialogPool]</c>.
    /// </summary>
    public Task InvalidateDialogHandleAsync(
        Guid handle,
        SqlConnection? connection = null,
        SqlTransaction? transaction = null,
        CancellationToken cancellationToken = default) =>
        _dialogPool.InvalidateHandleAsync(_currentModel.SchemaName, handle, connection, transaction, cancellationToken);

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
        EventId = 1001,
        EventName = "BusStarted",
        Level = LogLevel.Information,
        Message = "ServiceBroker.Net.Service instance '{ServiceInstanceId}' initialized against SQL target '{SqlTarget}' with {EndpointCount} configured endpoint(s) and max {MaxSqlWorkers} SQL receive worker(s).")]
    private static partial void LogBrokerStarted(ILogger logger, string serviceInstanceId, string sqlTarget, int endpointCount, int maxSqlWorkers);

    [LoggerMessage(
        EventId = 1011,
        EventName = "PayloadLoggingEnabledWarning",
        Level = LogLevel.Warning,
        Message = "ServiceBroker.Net.Service targeting '{SqlTarget}' has LogMessagePayloads enabled; disable this diagnostic option in production to prevent sensitive data leakage (NFR-011).")]
    private static partial void LogPayloadLoggingEnabledWarning(ILogger logger, string sqlTarget);
}
