using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Concrete <see cref="ConsumeContext{TMessage}"/> buffering downstream sends/publishes/responses for atomic <c>DeliveryAck</c> commit
/// and automatically propagating <c>CorrelationId</c> and <c>CausationId</c> (<c>FR-014</c>, <c>FR-030</c>, <c>FR-047</c>).
/// </summary>
internal sealed class ClientConsumeContext<TMessage> : ConsumeContext<TMessage>
    where TMessage : class
{
    private readonly MessageEnvelope _envelope;
    private readonly IServiceProvider _scopedProvider;
    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;
    private readonly List<OutgoingTransportMessage> _bufferedSends;
    private readonly List<OutgoingTransportMessage> _bufferedPublishes;
    private readonly BufferedResponseSlot _responseSlot;
    private readonly Lock _bufferLock;
    private readonly bool _expectsResponse;

    public ClientConsumeContext(
        TMessage message,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo brokerInfo,
        IServiceProvider scopedProvider,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        List<OutgoingTransportMessage> bufferedSends,
        List<OutgoingTransportMessage> bufferedPublishes,
        BufferedResponseSlot responseSlot,
        bool expectsResponse,
        CancellationToken cancellationToken,
        Lock? bufferLock = null)
    {
        Message = message;
        _envelope = envelope;
        BrokerInfo = brokerInfo;
        _scopedProvider = scopedProvider;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _timeProvider = timeProvider;
        _bufferedSends = bufferedSends;
        _bufferedPublishes = bufferedPublishes;
        _responseSlot = responseSlot;
        _bufferLock = bufferLock ?? new Lock();
        _expectsResponse = expectsResponse;
        CancellationToken = cancellationToken;
    }

    public TMessage Message { get; }
    public Guid MessageId => _envelope.MessageId;
    public string MessageType => _envelope.MessageType;
    public IReadOnlyList<string> MessageTypes => _envelope.MessageTypes;
    public int SchemaVersion => _envelope.SchemaVersion;
    public Guid? CorrelationId => _envelope.CorrelationId;
    public Guid? CausationId => _envelope.CausationId;
    public Guid? ConversationId => _envelope.ConversationId;
    public DateTimeOffset SentAt => _envelope.SentAt;
    public DateTimeOffset? ExpiresAt => _envelope.ExpiresAt;
    public string SourceService => _envelope.SourceService;
    public string DestinationService => _envelope.DestinationService ?? BrokerInfo.ServiceName;
    public string? ResponseService => _envelope.ResponseService;
    public IReadOnlyDictionary<string, string> Headers => _envelope.Headers;
    public CancellationToken CancellationToken { get; }
    public ServiceBrokerReceiveInfo BrokerInfo { get; }

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return ValueTask.FromResult<ISendEndpoint>(new BufferedSendEndpoint(
            endpointName,
            this,
            _scopedProvider,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            _bufferedSends,
            _bufferedPublishes,
            _responseSlot,
            _bufferLock));
    }

    public Task PublishAsync<TEvent>(TEvent message, CancellationToken cancellationToken = default) where TEvent : class =>
        PublishInternalAsync(message, configure: null, cancellationToken);

    public Task PublishAsync<TEvent>(TEvent message, Action<PublishContext<TEvent>> configure, CancellationToken cancellationToken = default) where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return PublishInternalAsync(message, configure, cancellationToken);
    }

    public async Task PublishBatchAsync<TEvent>(
        IEnumerable<TEvent> messages,
        Action<PublishContext<TEvent>>? configureEach = null,
        CancellationToken cancellationToken = default) where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        foreach (TEvent message in messages)
        {
            await PublishInternalAsync(message, configureEach, cancellationToken).ConfigureAwait(false);
        }
    }

    private Task PublishInternalAsync<TEvent>(
        TEvent message,
        Action<PublishContext<TEvent>>? configure,
        CancellationToken cancellationToken) where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(message);

        // Automatic CorrelationId & CausationId propagation + atomic ACK buffering (FR-014, FR-025, FR-047)
        var publishContext = new PublishContext<TEvent>(message);
        OutgoingMessagePipeline.ApplyAmbientCorrelation(publishContext, this);
        configure?.Invoke(publishContext);

        return OutgoingMessagePipeline.ExecuteSingleAsync(
            message,
            publishContext,
            isPublish: true,
            ServiceBrokerDiagnostics.Operations.Publish,
            explicitDestination: null,
            destinationService: null,
            messageKind: null,
            startProduceActivity: true,
            activeScopeProvider: _scopedProvider,
            scopeFactory: null,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            (envelope, bytes, _, ctx, _) =>
            {
                lock (_bufferLock)
                {
                    EnforceBufferedBatchLimit(_bufferedSends, _bufferedPublishes, _responseSlot, bytes.Length, _config.Options.MaxBatchPayloadBytes);
                    _bufferedPublishes.Add(new OutgoingTransportMessage(
                        string.Empty,
                        ctx.PartitionKey,
                        envelope.MessageTypes,
                        bytes));
                }

                return Task.CompletedTask;
            },
            cancellationToken);
    }

    public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default) where TResponse : class =>
        RespondInternalAsync(response, configure: null, cancellationToken);

    public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default) where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return RespondInternalAsync(response, configure, cancellationToken);
    }

    private async Task RespondInternalAsync<TResponse>(
        TResponse response,
        Action<SendContext<TResponse>>? configure,
        CancellationToken cancellationToken) where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(response);

        if (!_expectsResponse)
        {
            throw new InvalidOperationException(
                $"Cannot call RespondAsync for message '{MessageId}': the incoming message is not a Request/Response message expecting a reply.");
        }

        lock (_bufferLock)
        {
            if (_responseSlot.EnvelopeBytes.HasValue)
            {
                throw new InvalidOperationException("RespondAsync has already been called for this request delivery.");
            }
        }

        var sendContext = new SendContext<TResponse>(response);
        OutgoingMessagePipeline.ApplyAmbientCorrelation(sendContext, this);
        configure?.Invoke(sendContext);

        await OutgoingMessagePipeline.ExecuteSingleAsync(
            response,
            sendContext,
            isPublish: false,
            ServiceBrokerDiagnostics.Operations.Send,
            explicitDestination: null,
            destinationService: ResponseService,
            messageKind: ServiceBrokerHeaders.MessageKinds.Response,
            startProduceActivity: false,
            activeScopeProvider: _scopedProvider,
            scopeFactory: null,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            (_, bytes, _, _, _) =>
            {
                lock (_bufferLock)
                {
                    EnforceBufferedBatchLimit(_bufferedSends, _bufferedPublishes, _responseSlot, bytes.Length, _config.Options.MaxBatchPayloadBytes);
                    _responseSlot.Set(bytes);
                }

                return Task.CompletedTask;
            },
            cancellationToken).ConfigureAwait(false);
    }

    internal static void EnforceBufferedBatchLimit(
        List<OutgoingTransportMessage> bufferedSends,
        List<OutgoingTransportMessage> bufferedPublishes,
        BufferedResponseSlot responseSlot,
        int additionalBytes,
        int maxBatchPayloadBytes)
    {
        long total = additionalBytes;
        foreach (OutgoingTransportMessage send in bufferedSends)
        {
            total += send.EnvelopeJsonUtf8.Length;
        }

        foreach (OutgoingTransportMessage publish in bufferedPublishes)
        {
            total += publish.EnvelopeJsonUtf8.Length;
        }

        if (responseSlot.EnvelopeBytes is { } responseBytes)
        {
            total += responseBytes.Length;
        }

        if (total > maxBatchPayloadBytes)
        {
            throw new MessageTooLargeException(
                total > int.MaxValue ? int.MaxValue : (int)total,
                maxBatchPayloadBytes);
        }
    }

    private sealed class BufferedSendEndpoint(
        string endpointName,
        ConsumeContext incomingContext,
        IServiceProvider scopedProvider,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        List<OutgoingTransportMessage> bufferedSends,
        List<OutgoingTransportMessage> bufferedPublishes,
        BufferedResponseSlot responseSlot,
        Lock bufferLock) : ISendEndpoint
    {
        public string EndpointName => endpointName;

        public Task SendAsync<TOutgoing>(TOutgoing message, CancellationToken cancellationToken = default) where TOutgoing : class =>
            SendInternalAsync(message, configure: null, cancellationToken);

        public Task SendAsync<TOutgoing>(TOutgoing message, Action<SendContext<TOutgoing>> configure, CancellationToken cancellationToken = default) where TOutgoing : class
        {
            ArgumentNullException.ThrowIfNull(configure);
            return SendInternalAsync(message, configure, cancellationToken);
        }

        public async Task SendBatchAsync<TOutgoing>(
            IEnumerable<TOutgoing> messages,
            Action<SendContext<TOutgoing>>? configureEach = null,
            CancellationToken cancellationToken = default) where TOutgoing : class
        {
            ArgumentNullException.ThrowIfNull(messages);
            foreach (TOutgoing message in messages)
            {
                await SendInternalAsync(message, configureEach, cancellationToken).ConfigureAwait(false);
            }
        }

        private Task SendInternalAsync<TOutgoing>(
            TOutgoing message,
            Action<SendContext<TOutgoing>>? configure,
            CancellationToken cancellationToken) where TOutgoing : class
        {
            ArgumentNullException.ThrowIfNull(message);

            // Automatic CorrelationId & CausationId propagation per FR-014
            var sendContext = new SendContext<TOutgoing>(message);
            OutgoingMessagePipeline.ApplyAmbientCorrelation(sendContext, incomingContext);
            configure?.Invoke(sendContext);

            return OutgoingMessagePipeline.ExecuteSingleAsync(
                message,
                sendContext,
                isPublish: false,
                ServiceBrokerDiagnostics.Operations.Send,
                explicitDestination: endpointName,
                destinationService: null,
                messageKind: null,
                startProduceActivity: true,
                activeScopeProvider: scopedProvider,
                scopeFactory: null,
                config,
                registry,
                serializer,
                timeProvider,
                (envelope, bytes, _, ctx, _) =>
                {
                    lock (bufferLock)
                    {
                        EnforceBufferedBatchLimit(bufferedSends, bufferedPublishes, responseSlot, bytes.Length, config.Options.MaxBatchPayloadBytes);
                        bufferedSends.Add(new OutgoingTransportMessage(
                            endpointName,
                            ctx.PartitionKey,
                            envelope.MessageTypes,
                            bytes));
                    }

                    return Task.CompletedTask;
                },
                cancellationToken);
        }
    }
}
