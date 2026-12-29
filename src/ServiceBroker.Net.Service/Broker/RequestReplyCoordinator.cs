using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Coordinates dedicated per-request Service Broker dialogs with <c>LIFETIME</c> aligned to caller timeout,
/// resolves destination services and routing options, and awaits correlated responses via <see cref="PendingRequestRegistry"/>
/// (<c>FR-029</c>–<c>FR-031</c>).
/// </summary>
internal sealed class RequestReplyCoordinator : IRequestCoordinator
{
    private const int MinRequestDialogLifetimeSeconds = 2;
    private const int RequestDialogLifetimeGraceSeconds = 5;

    private readonly IReplyEndpointHost _replyEndpointHost;
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ISubscriptionRegistry _subscriptionRegistry;
    private readonly EndpointRoutingResolver _routingResolver;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SqlServerTransportOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly PendingRequestRegistry _pendingRequests;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="RequestReplyCoordinator"/> class.
    /// </summary>
    public RequestReplyCoordinator(
        IReplyEndpointHost replyEndpointHost,
        ITopologyStateProvider topologyStateProvider,
        ISubscriptionRegistry subscriptionRegistry,
        EndpointRoutingResolver routingResolver,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IOptions<SqlServerTransportOptions> options,
        IMessageSerializer serializer,
        PendingRequestRegistry pendingRequests,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(replyEndpointHost);
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(routingResolver);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(pendingRequests);

        _replyEndpointHost = replyEndpointHost;
        _topologyStateProvider = topologyStateProvider;
        _subscriptionRegistry = subscriptionRegistry;
        _routingResolver = routingResolver;
        _transactionFactory = transactionFactory;
        _transport = transport;
        _options = options.Value;
        _serializer = serializer;
        _pendingRequests = pendingRequests;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public string? ReplyQueueName => _replyEndpointHost.ReplyQueueName;

    /// <inheritdoc />
    public string? ReplyServiceUri => _replyEndpointHost.ReplyServiceUri;

    /// <inheritdoc />
    public bool IsDynamicReplyEndpoint => _replyEndpointHost.IsDynamicReplyEndpoint;

    /// <inheritdoc />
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

        string replyServiceUri = await _replyEndpointHost.EnsureInitializedAsync(cancellationToken).ConfigureAwait(false);

        if (requestEnvelopeJsonUtf8.Length > _options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(requestEnvelopeJsonUtf8.Length, _options.MaxMessageSizeBytes);
        }

        MessageEnvelope incomingEnvelope = _serializer.DeserializeEnvelope(requestEnvelopeJsonUtf8);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        string targetServiceUri = await ResolveRequestTargetServiceUriAsync(
            model,
            destinationEndpoint,
            incomingEnvelope,
            cancellationToken).ConfigureAwait(false);

        // Stamp ResponseService & sb-message-kind = "request" on the envelope transmitted over SQL Service Broker.
        var headers = new Dictionary<string, string>(incomingEnvelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Request,
        };

        MessageEnvelope stampedEnvelope = incomingEnvelope with
        {
            DestinationService = targetServiceUri,
            ResponseService = replyServiceUri,
            Headers = headers,
        };
        ReadOnlyMemory<byte> stampedBytes = _serializer.SerializeEnvelope(stampedEnvelope);

        int lifetimeSeconds = Math.Max(
            MinRequestDialogLifetimeSeconds,
            (int)Math.Ceiling(timeout.TotalSeconds) + RequestDialogLifetimeGraceSeconds);

        Guid conversationHandle;
        Task<BrokerRequestResult> pendingTask;
        await using (IBrokerTransactionContext tx = await _transactionFactory
            .BeginTransactionAsync(cancellationToken)
            .ConfigureAwait(false))
        {
            EndpointRoutingOptions? route = _routingResolver.Resolve(targetServiceUri);
            conversationHandle = await _transport.BeginDialogAsync(
                tx,
                replyServiceUri,
                targetServiceUri,
                model.MessagingContractUri,
                enableEncryption: route?.EnableDialogEncryption ?? false,
                lifetimeSeconds: lifetimeSeconds,
                brokerInstanceSpecifier: route?.RemoteBrokerInstanceGuid?.ToString("D") ?? SqlServiceBrokerTransport.CurrentDatabaseBrokerInstance,
                relatedConversationGroupId: route?.RelatedConversationGroupId,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            // Register awaiter BEFORE sending & committing SQL transaction so fast responders cannot race.
            pendingTask = _pendingRequests.Register(conversationHandle, incomingEnvelope.MessageId, timeout);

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
                _pendingRequests.TryRemove(conversationHandle);
                throw;
            }
        }

        try
        {
            return await pendingTask
                .WaitAsync(timeout, _timeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _pendingRequests.TryRemove(conversationHandle);
            await SafeEndDialogAutonomouslyAsync(conversationHandle).ConfigureAwait(false);
            throw new RequestTimeoutException(incomingEnvelope.MessageId, timeout);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _pendingRequests.TryRemove(conversationHandle);
            await SafeEndDialogAutonomouslyAsync(conversationHandle).ConfigureAwait(false);
            throw;
        }
    }

    internal async Task SafeEndDialogAutonomouslyAsync(Guid conversationHandle)
    {
        try
        {
            await _transactionFactory.ExecuteAutonomousAsync(
                (tx, ct) => _transport.EndConversationAsync(tx, conversationHandle, cancellationToken: ct),
                CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            // Already closed.
        }
        catch (Exception ex) when (ex is InvalidOperationException || SqlTransientErrorDetector.IsSqlException(ex))
        {
            // Best-effort cleanup on timeout/cancellation.
        }
    }

    private async Task<string> ResolveRequestTargetServiceUriAsync(
        ITopologyModel model,
        string? destinationEndpoint,
        MessageEnvelope envelope,
        CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(destinationEndpoint))
        {
            return _topologyStateProvider.ResolveTargetServiceUri(destinationEndpoint);
        }

        IReadOnlyList<string> messageTypes = envelope.MessageTypes;
        IReadOnlyList<string> subscribers = await _subscriptionRegistry
            .ResolveSubscriberServicesAsync(
                model.SchemaName,
                messageTypes,
                () => new MessageRoutingContext(
                    SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, envelope),
                    envelope.Headers),
                cancellationToken)
            .ConfigureAwait(false);

        if (subscribers.Count == 1)
        {
            return subscribers[0];
        }

        if (subscribers.Count == 0)
        {
            string primaryType = messageTypes.Count > 0 ? messageTypes[0] : ServiceBrokerServiceDefaults.UnknownMessageType;
            throw new ServiceBrokerConfigurationException(
                $"Cannot resolve destination endpoint for request '{primaryType}': no matching subscriber is registered in [sb].[Subscriptions] and no explicit destinationEndpoint was provided.");
        }

        throw new ServiceBrokerConfigurationException(
            $"Ambiguous destination for request: {subscribers.Count} endpoints subscribe to this request type. Specify an explicit destinationEndpoint in CreateRequestClient<TRequest>(destinationEndpoint).");
    }
}
