using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Data.SqlClient;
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
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages dedicated per-request Service Broker dialogs and dual-mode per-service-replica reply endpoints
/// (dynamic <c>AutoCreate</c> queue/service OR pre-provisioned static <c>ReplyEndpointName</c> for least-privilege
/// <c>ValidateOnly</c>/<c>None</c> deployments; <c>ADR-009</c>, <c>OQ-03</c>, <c>FR-029</c>–<c>FR-031</c>).
/// </summary>
public sealed partial class ReplyEndpointManager : IRequestCoordinator, IHostedService, IDisposable
{
    /// <summary>Canonical logical message type URN for Request/Response remote fault replies (<c>SPEC-05</c> Section 5.2).</summary>
    public const string RequestFaultMessageTypeUrn = RequestFaultPayload.MessageTypeUrn;

    private const int MinRequestDialogLifetimeSeconds = 2;
    private const int RequestDialogLifetimeGraceSeconds = 5;
    private const int DynamicReplySlugLength = 12;

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IDialogPool _dialogPool;
    private readonly ISubscriptionRegistry _subscriptionRegistry;
    private readonly IDynamicReplyTopologyStore _topologyStore;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly ServiceBrokerSystemMessageHandler _systemHandler;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;

    private readonly ConcurrentDictionary<Guid, PendingRequest> _pending = new();
    private readonly SemaphoreSlim _initGate = new(1, 1);

    private CancellationTokenSource? _workerCts;
    private Task? _workerTask;
    private string? _replyQueueName;
    private string? _replyServiceUri;
    private bool _isDynamicReplyEndpoint;
    private volatile bool _initialized;
    private int _stopping;

    /// <summary>
    /// Initializes a new instance of the <see cref="ReplyEndpointManager"/> class.
    /// </summary>
    public ReplyEndpointManager(
        ITopologyStateProvider topologyStateProvider,
        IDialogPool dialogPool,
        ISubscriptionRegistry subscriptionRegistry,
        IDynamicReplyTopologyStore topologyStore,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        IMessageSerializer serializer,
        ServiceBrokerSystemMessageHandler systemHandler,
        ILogger<ReplyEndpointManager>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(topologyStore);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(systemHandler);

        _topologyStateProvider = topologyStateProvider;
        _dialogPool = dialogPool;
        _subscriptionRegistry = subscriptionRegistry;
        _topologyStore = topologyStore;
        _transactionFactory = transactionFactory;
        _transport = transport;
        _options = options.Value;
        _serializer = serializer;
        _systemHandler = systemHandler;
        _logger = logger ?? (ILogger)NullLogger<ReplyEndpointManager>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the active SQL reply queue name once initialized, or <see langword="null"/> if not yet initialized.</summary>
    public string? ReplyQueueName => _replyQueueName;

    /// <summary>Gets the active SQL Service Broker reply service URI once initialized, or <see langword="null"/> if not yet initialized.</summary>
    public string? ReplyServiceUri => _replyServiceUri;

    /// <summary>Gets whether this replica created a dynamic per-instance reply endpoint (dropped on clean shutdown).</summary>
    public bool IsDynamicReplyEndpoint => _isDynamicReplyEndpoint;

    /// <inheritdoc />
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        // Eagerly attach to pre-provisioned static reply endpoint when configured (zero DDL, OQ-03);
        // dynamic reply endpoints initialize lazily on first Request to avoid unnecessary DDL/connections when unused.
        if (!string.IsNullOrWhiteSpace(_options.ReplyEndpointName))
        {
            await EnsureInitializedAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        Interlocked.Exchange(ref _stopping, 1);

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

        // Fail any still-awaiting requests cleanly
        foreach (KeyValuePair<Guid, PendingRequest> kvp in _pending)
        {
            if (_pending.TryRemove(kvp.Key, out PendingRequest? pending))
            {
                pending.Tcs.TrySetCanceled(CancellationToken.None);
            }
        }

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

    /// <summary>
    /// Opens a dedicated one-shot Service Broker dialog with <c>LIFETIME</c> aligned to <paramref name="timeout"/>,
    /// sends the request envelope, and awaits the correlated response or remote fault reply (<c>FR-029</c>–<c>FR-031</c>).
    /// </summary>
    public async Task<BrokerRequestResult> SendRequestAsync(
        string? destinationEndpoint,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        if (timeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Request timeout must be greater than zero.");
        }

        await EnsureInitializedAsync(cancellationToken).ConfigureAwait(false);

        if (requestEnvelopeJsonUtf8.Length > _options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(requestEnvelopeJsonUtf8.Length, _options.MaxMessageSizeBytes);
        }

        MessageEnvelope incomingEnvelope = _serializer.DeserializeEnvelope(requestEnvelopeJsonUtf8);
        TopologyModel model = _topologyStateProvider.CurrentModel;

        string targetServiceUri = await ResolveRequestTargetServiceUriAsync(
            model,
            destinationEndpoint,
            incomingEnvelope.MessageTypes,
            cancellationToken).ConfigureAwait(false);

        // Stamp ResponseService & sb-message-kind = "request" on the envelope transmitted over SQL Service Broker
        var headers = new Dictionary<string, string>(incomingEnvelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Request,
        };

        MessageEnvelope stampedEnvelope = incomingEnvelope with
        {
            DestinationService = targetServiceUri,
            ResponseService = _replyServiceUri,
            Headers = headers,
        };
        ReadOnlyMemory<byte> stampedBytes = _serializer.SerializeEnvelope(stampedEnvelope);

        int lifetimeSeconds = Math.Max(
            MinRequestDialogLifetimeSeconds,
            (int)Math.Ceiling(timeout.TotalSeconds) + RequestDialogLifetimeGraceSeconds);
        var pending = new PendingRequest(
            incomingEnvelope.MessageId,
            timeout,
            new TaskCompletionSource<BrokerRequestResult>(TaskCreationOptions.RunContinuationsAsynchronously));

        Guid conversationHandle;
        await using (IBrokerTransactionContext tx = await _transactionFactory
            .BeginTransactionAsync(cancellationToken)
            .ConfigureAwait(false))
        {
            Configuration.EndpointRoutingOptions? route = _dialogPool.ResolveRoutingOptions(targetServiceUri);
            conversationHandle = await _transport.BeginDialogAsync(
                tx,
                _replyServiceUri!,
                targetServiceUri,
                model.MessagingContractUri,
                enableEncryption: route?.EnableDialogEncryption ?? false,
                lifetimeSeconds: lifetimeSeconds,
                brokerInstanceSpecifier: route?.RemoteBrokerInstanceGuid?.ToString("D"),
                relatedConversationGroupId: route?.RelatedConversationGroupId,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            // Register awaiter BEFORE committing SQL transaction so fast responders cannot race
            _pending[conversationHandle] = pending;

            try
            {
                await _transport.SendAsync(
                    tx,
                    conversationHandle,
                    model.EnvelopeMessageTypeUri,
                    stampedBytes,
                    cancellationToken).ConfigureAwait(false);

                await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                _pending.TryRemove(conversationHandle, out _);
                throw;
            }
        }

        try
        {
            return await pending.Tcs.Task
                .WaitAsync(timeout, _timeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _pending.TryRemove(conversationHandle, out _);
            await SafeEndDialogAutonomouslyAsync(conversationHandle).ConfigureAwait(false);
            throw new RequestTimeoutException(incomingEnvelope.MessageId, timeout);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _pending.TryRemove(conversationHandle, out _);
            await SafeEndDialogAutonomouslyAsync(conversationHandle).ConfigureAwait(false);
            throw;
        }
    }

    private async Task EnsureInitializedAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _stopping) != 0)
        {
            throw new OperationCanceledException(cancellationToken);
        }

        if (_initialized)
        {
            return;
        }

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref _stopping) != 0)
            {
                throw new OperationCanceledException(cancellationToken);
            }

            if (_initialized)
            {
                return;
            }

            await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
            TopologyModel model = _topologyStateProvider.CurrentModel;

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
            _workerTask = RunReplyReceiveLoopAsync(model.SchemaName, _replyQueueName, _workerCts.Token);
            _initialized = true;
            LogReplyEndpointReady(_logger, _replyServiceUri, _replyQueueName, _isDynamicReplyEndpoint ? "Dynamic" : "Static");
        }
        finally
        {
            _initGate.Release();
        }
    }

    private async Task<string> ResolveRequestTargetServiceUriAsync(
        TopologyModel model,
        string? destinationEndpoint,
        IReadOnlyList<string> messageTypes,
        CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(destinationEndpoint))
        {
            return _topologyStateProvider.ResolveTargetServiceUri(destinationEndpoint);
        }

        IReadOnlyList<string> subscribers = await _subscriptionRegistry
            .ResolveSubscriberServicesAsync(model.SchemaName, messageTypes, cancellationToken)
            .ConfigureAwait(false);

        if (subscribers.Count == 1)
        {
            return subscribers[0];
        }

        if (subscribers.Count == 0)
        {
            string primaryType = messageTypes.Count > 0 ? messageTypes[0] : "(unknown)";
            throw new ServiceBrokerConfigurationException(
                $"Cannot resolve destination endpoint for request '{primaryType}': no subscriber is registered in [sb].[Subscriptions] and no explicit destinationEndpoint was provided.");
        }

        throw new ServiceBrokerConfigurationException(
            $"Ambiguous destination for request: {subscribers.Count} endpoints subscribe to this request type. Specify an explicit destinationEndpoint in CreateRequestClient<TRequest>(destinationEndpoint).");
    }

    private Task RunReplyReceiveLoopAsync(string schemaName, string queueName, CancellationToken stoppingToken) =>
        SqlQueueReceiveLoop.RunAsync(
            _transactionFactory,
            _transport,
            _options,
            schemaName,
            queueName,
            _logger,
            _timeProvider,
            logger => LogReplyWorkerRecovered(logger, queueName),
            (logger, delayMs, ex) => LogReplyWorkerError(logger, queueName, delayMs, ex),
            ProcessReplyBatchAsync,
            stoppingToken);

    private async Task ProcessReplyBatchAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<ReceivedBrokerMessage> batch,
        List<Action> postCommitActions,
        CancellationToken cancellationToken)
    {
        var endedHandles = new HashSet<Guid>();

        foreach (ReceivedBrokerMessage message in batch)
        {
            if (endedHandles.Contains(message.ConversationHandle))
            {
                // Responder sent Reply + EndDialog in the same RECEIVE batch; handle was already ended in this transaction.
                continue;
            }

            if (await _systemHandler.TryHandleAsync(
                    transaction,
                    message,
                    onEndDialog: (handle, _) =>
                    {
                        postCommitActions.Add(() =>
                        {
                            if (_pending.TryRemove(handle, out PendingRequest? abandoned))
                            {
                                abandoned.Tcs.TrySetException(new RequestFaultException(
                                    abandoned.RequestMessageId,
                                    typeof(InvalidOperationException).FullName!,
                                    "Responder closed the request conversation without sending a response."));
                            }
                        });

                        return Task.CompletedTask;
                    },
                    onDialogError: (handle, error, _) =>
                    {
                        postCommitActions.Add(() =>
                        {
                            if (_pending.TryRemove(handle, out PendingRequest? failed))
                            {
                                Exception ex = error.Code == SqlErrorNumbers.DialogLifetimeExpired
                                    ? new RequestTimeoutException(failed.RequestMessageId, failed.Timeout)
                                    : new RequestFaultException(
                                        failed.RequestMessageId,
                                        "SqlServer.ServiceBroker.Error",
                                        string.Create(CultureInfo.InvariantCulture, $"Service Broker dialog error {error.Code}: {error.Description}"),
                                        error.Code?.ToString(CultureInfo.InvariantCulture));
                                failed.Tcs.TrySetException(ex);
                            }
                        });

                        return Task.CompletedTask;
                    },
                    cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                endedHandles.Add(message.ConversationHandle);
                continue;
            }

            // Application reply or fault envelope received -> complete pending awaiter after SQL commit and close dialog cleanly!
            bool isFault = DetectFaultEnvelope(message.MessageBody);
            Guid replyHandle = message.ConversationHandle;
            ReadOnlyMemory<byte> replyBody = message.MessageBody;
            postCommitActions.Add(() =>
            {
                if (_pending.TryRemove(replyHandle, out PendingRequest? pending))
                {
                    pending.Tcs.TrySetResult(new BrokerRequestResult(isFault, replyBody));
                }
            });

            try
            {
                await _transport.EndConversationAsync(
                    transaction,
                    message.ConversationHandle,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Already closed.
            }

            endedHandles.Add(message.ConversationHandle);
        }
    }

    private bool DetectFaultEnvelope(ReadOnlyMemory<byte> envelopeBytes)
    {
        try
        {
            MessageEnvelope env = _serializer.DeserializeEnvelope(envelopeBytes);
            if (string.Equals(env.MessageType, RequestFaultMessageTypeUrn, StringComparison.Ordinal))
            {
                return true;
            }

            if (env.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                && string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Fault, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }
        catch (MessageSerializationException)
        {
            // Let client handle deserialization error cleanly.
        }

        return false;
    }

    private async Task SafeEndDialogAutonomouslyAsync(Guid conversationHandle)
    {
        try
        {
            await _transactionFactory.ExecuteAutonomousAsync(
                (tx, ct) => _transport.EndConversationAsync(tx, conversationHandle, cancellationToken: ct),
                CancellationToken.None).ConfigureAwait(false);
        }
        catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            // Already closed.
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
        {
            // Best-effort cleanup on timeout/cancellation.
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _workerCts?.Dispose();
        _initGate.Dispose();
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReplyEndpointReady,
        Level = LogLevel.Information,
        Message = "Request/Response reply endpoint '{ReplyServiceUri}' on queue '{ReplyQueueName}' initialized ({Mode} mode).")]
    private static partial void LogReplyEndpointReady(ILogger logger, string replyServiceUri, string replyQueueName, string mode);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReplyWorkerTransientOutage,
        Level = LogLevel.Warning,
        Message = "Reply receive worker for queue '{ReplyQueueName}' encountered a transient outage; retrying in {DelayMs} ms.")]
    private static partial void LogReplyWorkerError(ILogger logger, string replyQueueName, int delayMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ReplyWorkerConnectivityRecovered,
        Level = LogLevel.Information,
        Message = "Reply receive worker for queue '{ReplyQueueName}' recovered SQL connectivity cleanly.")]
    private static partial void LogReplyWorkerRecovered(ILogger logger, string replyQueueName);

    private sealed record PendingRequest(
        Guid RequestMessageId,
        TimeSpan Timeout,
        TaskCompletionSource<BrokerRequestResult> Tcs);
}
