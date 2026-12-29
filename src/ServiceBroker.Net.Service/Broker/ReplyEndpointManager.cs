using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Hosts and manages the dual-mode per-service-replica reply endpoint
/// (dynamic <c>AutoCreate</c> queue/service OR pre-provisioned static <c>ReplyEndpointName</c> for least-privilege
/// <c>ValidateOnly</c>/<c>None</c> deployments; <c>ADR-009</c>, <c>OQ-03</c>, <c>FR-029</c>–<c>FR-031</c>).
/// </summary>
internal sealed partial class ReplyEndpointManager : BackgroundService, IReplyEndpointHost
{
    /// <summary>Canonical logical message type URN for Request/Response remote fault replies (<c>SPEC-05</c> Section 5.2).</summary>
    public const string RequestFaultMessageTypeUrn = RequestFaultPayload.MessageTypeUrn;

    private const int DynamicReplySlugLength = 12;

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IDynamicReplyTopologyStore _topologyStore;
    private readonly SqlServerTransportOptions _options;
    private readonly ReplyReceiveWorker _replyWorker;
    private readonly PendingRequestRegistry _pendingRequests;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _initGate = new(1, 1);

    private CancellationTokenSource? _workerCts;
    private Task? _workerTask;
    private string? _replyQueueName;
    private string? _replyServiceUri;
    private bool _isDynamicReplyEndpoint;
    private volatile bool _initialized;
    private int _stopping;
    private int _backgroundStartupActive;

    /// <summary>
    /// Initializes a new instance of the <see cref="ReplyEndpointManager"/> class.
    /// </summary>
    public ReplyEndpointManager(
        ITopologyStateProvider topologyStateProvider,
        IDynamicReplyTopologyStore topologyStore,
        IOptions<SqlServerTransportOptions> options,
        ReplyReceiveWorker replyWorker,
        PendingRequestRegistry pendingRequests,
        ILogger<ReplyEndpointManager>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(topologyStore);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(replyWorker);
        ArgumentNullException.ThrowIfNull(pendingRequests);

        _topologyStateProvider = topologyStateProvider;
        _topologyStore = topologyStore;
        _options = options.Value;
        _replyWorker = replyWorker;
        _pendingRequests = pendingRequests;
        _logger = logger ?? (ILogger)NullLogger<ReplyEndpointManager>.Instance;
    }

    /// <inheritdoc />
    public string? ReplyQueueName => _replyQueueName;

    /// <inheritdoc />
    public string? ReplyServiceUri => _replyServiceUri;

    /// <inheritdoc />
    public bool IsDynamicReplyEndpoint => _isDynamicReplyEndpoint;

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Eagerly attach to pre-provisioned static reply endpoint in the background so Kestrel starts
        // and /health/live responds 200 OK immediately even while SQL Server is unreachable.
        if (string.IsNullOrWhiteSpace(_options.ReplyEndpointName))
        {
            return;
        }

        Interlocked.Exchange(ref _backgroundStartupActive, 1);
        try
        {
            await Task.Yield();
            ITopologyModel? model = await SqlQueueReceiveLoop
                .TryInitializeTopologyAsync(
                    _topologyStateProvider,
                    _options,
                    _logger,
                    TimeProvider.System,
                    stoppingToken)
                .ConfigureAwait(false);
            if (model is null || stoppingToken.IsCancellationRequested || Volatile.Read(ref _stopping) != 0)
            {
                return;
            }

            await EnsureInitializedAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested || Volatile.Read(ref _stopping) != 0)
        {
            // Expected on host shutdown during startup retry.
        }
        finally
        {
            Interlocked.Exchange(ref _backgroundStartupActive, 0);
        }
    }

    /// <inheritdoc />
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        Interlocked.Exchange(ref _stopping, 1);
        await base.StopAsync(cancellationToken).ConfigureAwait(false);

        // Wait for any in-flight lazy initialization to finish or observe _stopping before tearing down.
        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        CancellationTokenSource? workerCts;
        Task? workerTask;
        bool isDynamic;
        string? replyQueueName;
        string? replyServiceUri;
        try
        {
            workerCts = _workerCts;
            workerTask = _workerTask;
            isDynamic = _isDynamicReplyEndpoint;
            replyQueueName = _replyQueueName;
            replyServiceUri = _replyServiceUri;
        }
        finally
        {
            _initGate.Release();
        }

        // Fail any still-awaiting requests cleanly and close late registrations.
        _pendingRequests.CancelAll();

        if (workerCts is not null)
        {
            await workerCts.CancelAsync().ConfigureAwait(false);
        }

        if (workerTask is not null)
        {
            try
            {
                await workerTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected on shutdown.
            }
        }

        if (isDynamic && replyQueueName is not null && replyServiceUri is not null)
        {
            await _topologyStore
                .TryDropDynamicReplyEndpointAsync(_topologyStateProvider.CurrentModel.SchemaName, replyQueueName, replyServiceUri, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task<string> EnsureInitializedAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _stopping) != 0)
        {
            throw new OperationCanceledException(cancellationToken);
        }

        if (_initialized && _replyServiceUri is string initializedUri)
        {
            return initializedUri;
        }

        if (!string.IsNullOrWhiteSpace(_options.ReplyEndpointName)
            && Volatile.Read(ref _backgroundStartupActive) != 0
            && !_topologyStateProvider.IsInitialized)
        {
            throw new BrokerUnavailableException("Static reply endpoint is not ready yet; waiting for SQL Server startup initialization.");
        }

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref _stopping) != 0)
            {
                throw new OperationCanceledException(cancellationToken);
            }

            if (_initialized && _replyServiceUri is string alreadyInitializedUri)
            {
                return alreadyInitializedUri;
            }

            await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
            ITopologyModel model = _topologyStateProvider.CurrentModel;

            if (!string.IsNullOrWhiteSpace(model.StaticReplyQueueName)
                && !string.IsNullOrWhiteSpace(model.StaticReplyServiceUri))
            {
                _replyQueueName = model.StaticReplyQueueName;
                _replyServiceUri = model.StaticReplyServiceUri;
                _isDynamicReplyEndpoint = false;
            }
            else if (_options.ProvisioningMode == ProvisioningMode.AutoCreate)
            {
                string slug = Guid.NewGuid().ToString("N")[..DynamicReplySlugLength];
                string queueName = TopologyModel.FormatReplyQueueName(slug);
                string serviceUri = TopologyModel.FormatReplyServiceUri(model.ServicePrefix, model.BrokerServiceName, slug);

                await _topologyStore
                    .CreateDynamicReplyEndpointAsync(model.SchemaName, queueName, serviceUri, model.MessagingContractUri, cancellationToken)
                    .ConfigureAwait(false);

                _replyQueueName = queueName;
                _replyServiceUri = serviceUri;
                _isDynamicReplyEndpoint = true;
            }
            else
            {
                throw new ServiceBrokerConfigurationException(
                    $"Request/Response requires SqlServerTransportOptions.ReplyEndpointName to be configured when ProvisioningMode is '{_options.ProvisioningMode}' (zero-DDL least-privilege mode; ADR-009, OQ-03).");
            }

            _workerCts = new CancellationTokenSource();
            _workerTask = _replyWorker.RunAsync(model.SchemaName, _replyQueueName, _workerCts.Token);
            _initialized = true;
            LogReplyEndpointReady(_logger, _replyServiceUri, _replyQueueName, _isDynamicReplyEndpoint ? "Dynamic" : "Static");
            return _replyServiceUri;
        }
        finally
        {
            _initGate.Release();
        }
    }

    /// <inheritdoc />
    public override void Dispose()
    {
        _workerCts?.Dispose();
        _initGate.Dispose();
        base.Dispose();
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReplyEndpointReady,
        Level = LogLevel.Information,
        Message = "Request/Response reply endpoint '{ReplyServiceUri}' on queue '{ReplyQueueName}' initialized ({Mode} mode).")]
    private static partial void LogReplyEndpointReady(ILogger logger, string replyServiceUri, string replyQueueName, string mode);
}
