using System.Collections.Concurrent;
using System.Transactions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Core server-side Service Broker engine inside <c>ServiceBroker.Net.Service</c> coordinating
/// topology readiness/registration, point-to-point SQL <c>SEND</c>, and basic dialog handle caching
/// (expanded to full multi-slot <c>DialogPoolManager</c> with rotation in Phase 5).
/// </summary>
public sealed class BrokerEngine : IDisposable
{
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly TopologyProvisioner _provisioner;
    private readonly SqlServerTransportOptions _options;
    private readonly SemaphoreSlim _topologyGate = new(1, 1);
    private readonly ConcurrentDictionary<string, EndpointTopologyDefinition> _registeredEndpoints = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, Guid> _dialogHandles = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _dialogLocks = new(StringComparer.OrdinalIgnoreCase);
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
        IOptions<SqlServerTransportOptions> options,
        ILogger<BrokerEngine>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(provisioner);
        ArgumentNullException.ThrowIfNull(options);

        _connectionFactory = connectionFactory;
        _transport = transport;
        _provisioner = provisioner;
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

    /// <summary>
    /// Ensures base startup topology readiness and provisioning/validation have completed.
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

            TopologyOptions topoOptions = _options.ToTopologyOptions(_registeredEndpoints.Values);
            TopologyModel model = TopologyModel.Build(topoOptions);
            await _provisioner.ProvisionAsync(model, topoOptions, cancellationToken).ConfigureAwait(false);
            _currentModel = model;
            _initialized = true;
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

            _registeredEndpoints[validEndpoint] = new EndpointTopologyDefinition(validEndpoint, enableNativePoisonHandling);
            TopologyOptions topoOptions = _options.ToTopologyOptions(_registeredEndpoints.Values);
            TopologyModel updatedModel = TopologyModel.Build(topoOptions);
            await _provisioner.ProvisionAsync(updatedModel, topoOptions, cancellationToken).ConfigureAwait(false);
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
    /// Sends a serialized canonical JSON envelope point-to-point to <paramref name="endpointName"/> inside a committed SQL transaction.
    /// </summary>
    public async Task SendAsync(
        string endpointName,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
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

        await SendOnTransactionAsync(connection, transaction, targetServiceUri, envelopeUtf8Bytes, cancellationToken)
            .ConfigureAwait(false);

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Executes a native SQL Service Broker <c>SEND</c> on an already-open caller/receive <see cref="SqlTransaction"/>
    /// (ensuring dialog creation occurs autonomously outside the transaction so rollbacks never corrupt cached handles).
    /// </summary>
    public async Task SendOnTransactionAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string targetServiceUri,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        EnforcePayloadSize(envelopeUtf8Bytes.Length);

        Guid handle = await GetOrCreateDialogHandleAsync(targetServiceUri, cancellationToken).ConfigureAwait(false);

        try
        {
            await _transport
                .SendAsync(connection, transaction, handle, _currentModel.EnvelopeMessageTypeUri, envelopeUtf8Bytes, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number is 8426 or 8429 or 8462)
        {
            InvalidateDialogHandle(handle);
            Guid replacement = await GetOrCreateDialogHandleAsync(targetServiceUri, cancellationToken).ConfigureAwait(false);
            await _transport
                .SendAsync(connection, transaction, replacement, _currentModel.EnvelopeMessageTypeUri, envelopeUtf8Bytes, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Removes a closed or errored conversation handle from the in-memory cache.
    /// </summary>
    public void InvalidateDialogHandle(Guid handle)
    {
        foreach (KeyValuePair<string, Guid> entry in _dialogHandles)
        {
            if (entry.Value == handle)
            {
                _dialogHandles.TryRemove(entry);
            }
        }
    }

    private async Task<Guid> GetOrCreateDialogHandleAsync(string targetServiceUri, CancellationToken cancellationToken)
    {
        if (_dialogHandles.TryGetValue(targetServiceUri, out Guid existing))
        {
            return existing;
        }

        SemaphoreSlim gate = _dialogLocks.GetOrAdd(targetServiceUri, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_dialogHandles.TryGetValue(targetServiceUri, out existing))
            {
                return existing;
            }

            // Autonomous dialog creation outside caller transaction (ADR-011 / SPEC-07)
            using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await using SqlConnection conn = await _connectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);
            await using var tx = (SqlTransaction)await conn
                .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
                .ConfigureAwait(false);

            Guid handle = await _transport.BeginDialogAsync(
                conn,
                tx,
                _currentModel.BusInitiatorServiceUri,
                targetServiceUri,
                _currentModel.MessagingContractUri,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            suppress.Complete();

            _dialogHandles[targetServiceUri] = handle;
            return handle;
        }
        finally
        {
            gate.Release();
        }
    }

    private void EnforcePayloadSize(int length)
    {
        if (length > _options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(length, _options.MaxMessageSizeBytes);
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
        foreach (SemaphoreSlim gate in _dialogLocks.Values)
        {
            gate.Dispose();
        }

        _dialogLocks.Clear();
    }
}
