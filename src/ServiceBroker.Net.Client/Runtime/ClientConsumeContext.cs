using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Scoped ambient accessor storing the active <see cref="ConsumeContext"/> inside a per-message <see cref="AsyncServiceScope"/>
/// so scoped <see cref="ISendEndpointProvider"/> and <see cref="IPublishEndpoint"/> automatically inherit correlation and atomic buffering (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ConsumeContextAccessor
{
    public ConsumeContext? Current { get; set; }
}

/// <summary>
/// Composes and executes <see cref="IConsumeFilter"/>, <see cref="ISendFilter"/>, and <see cref="IPublishFilter"/> chains in strict FIFO registration order (<c>FR-019</c>).
/// </summary>
internal static class FilterPipelineExecutor
{
    public static Task ExecuteSendFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        SendContext context,
        Func<SendContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
    {
        if (filterTypes.Count == 0)
        {
            return terminal(context, cancellationToken);
        }

        Func<SendContext, CancellationToken, Task> next = terminal;
        for (int i = filterTypes.Count - 1; i >= 0; i--)
        {
            var filter = (ISendFilter)serviceProvider.GetRequiredService(filterTypes[i]);
            Func<SendContext, CancellationToken, Task> capturedNext = next;
            next = (ctx, ct) => filter.InvokeAsync(ctx, capturedNext, ct);
        }

        return next(context, cancellationToken);
    }

    public static Task ExecutePublishFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        SendContext context,
        Func<SendContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
    {
        if (filterTypes.Count == 0)
        {
            return terminal(context, cancellationToken);
        }

        Func<SendContext, CancellationToken, Task> next = terminal;
        for (int i = filterTypes.Count - 1; i >= 0; i--)
        {
            var filter = (IPublishFilter)serviceProvider.GetRequiredService(filterTypes[i]);
            Func<SendContext, CancellationToken, Task> capturedNext = next;
            next = (ctx, ct) => filter.InvokeAsync(ctx, capturedNext, ct);
        }

        return next(context, cancellationToken);
    }

    public static Task ExecuteConsumeFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
    {
        if (filterTypes.Count == 0)
        {
            return terminal(context, cancellationToken);
        }

        Func<ConsumeContext, CancellationToken, Task> next = terminal;
        for (int i = filterTypes.Count - 1; i >= 0; i--)
        {
            var filter = (IConsumeFilter)serviceProvider.GetRequiredService(filterTypes[i]);
            Func<ConsumeContext, CancellationToken, Task> capturedNext = next;
            next = (ctx, ct) => filter.InvokeAsync(ctx, capturedNext, ct);
        }

        return next(context, cancellationToken);
    }
}

/// <summary>
/// Holds a single buffered Request/Response reply envelope for atomic transmission inside <c>DeliveryAck</c>.
/// </summary>
internal sealed class BufferedResponseSlot
{
    public ReadOnlyMemory<byte>? EnvelopeBytes { get; private set; }

    public void Set(ReadOnlyMemory<byte> bytes)
    {
        if (EnvelopeBytes.HasValue)
        {
            throw new InvalidOperationException("RespondAsync has already been called for this request delivery.");
        }

        EnvelopeBytes = bytes;
    }

    public void Clear() => EnvelopeBytes = null;
}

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

    private async Task PublishInternalAsync<TEvent>(
        TEvent message,
        Action<PublishContext<TEvent>>? configure,
        CancellationToken cancellationToken) where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(message);

        // Automatic CorrelationId & CausationId propagation + atomic ACK buffering (FR-014, FR-025, FR-047)
        var publishContext = new PublishContext<TEvent>(message)
        {
            CorrelationId = CorrelationId ?? MessageId,
            CausationId = MessageId,
            ConversationId = ConversationId,
        };
        configure?.Invoke(publishContext);

        await FilterPipelineExecutor.ExecutePublishFiltersAsync(
            _scopedProvider,
            _config.GlobalPublishFilterTypes,
            publishContext,
            (ctx, _) =>
            {
                RegisteredMessageType reg = _registry.Register(message.GetType());
                using Activity? activity = ServiceBrokerDiagnostics.StartClientProduceActivity(
                    "publish",
                    reg.PrimaryUrn,
                    ctx.MessageId,
                    reg.PrimaryUrn,
                    ctx.CorrelationId,
                    ctx.ConversationId);

                MessageEnvelope envelope = EnvelopeFactory.Create(
                    message,
                    _registry,
                    _serializer,
                    _config.Options.ApplicationName,
                    destinationService: null,
                    ctx,
                    _timeProvider);

                ReadOnlyMemory<byte> bytes = _serializer.SerializeEnvelope(envelope);
                activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, bytes.Length);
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
            cancellationToken).ConfigureAwait(false);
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

        var sendContext = new SendContext<TResponse>(response)
        {
            CorrelationId = CorrelationId ?? MessageId,
            CausationId = MessageId,
            ConversationId = ConversationId,
        };
        configure?.Invoke(sendContext);

        await FilterPipelineExecutor.ExecuteSendFiltersAsync(
            _scopedProvider,
            _config.GlobalSendFilterTypes,
            sendContext,
            (ctx, _) =>
            {
                MessageEnvelope responseEnvelope = EnvelopeFactory.Create(
                    response,
                    _registry,
                    _serializer,
                    _config.Options.ApplicationName,
                    destinationService: ResponseService,
                    ctx,
                    _timeProvider,
                    messageKind: "response");

                ReadOnlyMemory<byte> bytes = _serializer.SerializeEnvelope(responseEnvelope);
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

        private async Task SendInternalAsync<TOutgoing>(
            TOutgoing message,
            Action<SendContext<TOutgoing>>? configure,
            CancellationToken cancellationToken) where TOutgoing : class
        {
            ArgumentNullException.ThrowIfNull(message);

            // Automatic CorrelationId & CausationId propagation per FR-014
            var sendContext = new SendContext<TOutgoing>(message)
            {
                CorrelationId = incomingContext.CorrelationId ?? incomingContext.MessageId,
                CausationId = incomingContext.MessageId,
                ConversationId = incomingContext.ConversationId,
            };
            configure?.Invoke(sendContext);

            await FilterPipelineExecutor.ExecuteSendFiltersAsync(
                scopedProvider,
                config.GlobalSendFilterTypes,
                sendContext,
                (ctx, _) =>
                {
                    RegisteredMessageType reg = registry.Register(message.GetType());
                    using Activity? activity = ServiceBrokerDiagnostics.StartClientProduceActivity(
                        "send",
                        endpointName,
                        ctx.MessageId,
                        reg.PrimaryUrn,
                        ctx.CorrelationId,
                        ctx.ConversationId);

                    MessageEnvelope envelope = EnvelopeFactory.Create(
                        message,
                        registry,
                        serializer,
                        config.Options.ApplicationName,
                        destinationService: null,
                        ctx,
                        timeProvider);

                    ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);
                    activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, bytes.Length);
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
                cancellationToken).ConfigureAwait(false);
        }
    }
}

internal static class EnvelopeFactory
{
    public static MessageEnvelope Create<TMessage>(
        TMessage message,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        string sourceService,
        string? destinationService,
        SendContext context,
        TimeProvider timeProvider,
        string? messageKind = null) where TMessage : class
    {
        RegisteredMessageType reg = registry.Register(message.GetType());
        DateTimeOffset now = timeProvider.GetUtcNow();
        Guid messageId = context.MessageId != Guid.Empty ? context.MessageId : Guid.CreateVersion7();

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, string> kvp in context.Headers)
        {
            if (string.IsNullOrWhiteSpace(kvp.Key))
            {
                throw new ServiceBrokerConfigurationException("Message header keys must be non-empty.");
            }

            if (kvp.Key.StartsWith("sb-", StringComparison.OrdinalIgnoreCase))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Header '{kvp.Key}' uses the reserved 'sb-' prefix and cannot be set by user code (SPEC-05 Section 4).");
            }

            headers[kvp.Key] = kvp.Value;
        }

        if (!string.IsNullOrWhiteSpace(messageKind))
        {
            headers[ServiceBrokerHeaders.MessageKind] = messageKind;
        }

        if (!string.IsNullOrWhiteSpace(context.PartitionKey))
        {
            headers[ServiceBrokerHeaders.PartitionKey] = context.PartitionKey;
        }

        if (!headers.ContainsKey(ServiceBrokerHeaders.TraceParent))
        {
            ServiceBrokerDiagnostics.InjectTraceContext(headers);
        }

        return new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = messageId,
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SchemaVersion = reg.SchemaVersion,
            CorrelationId = context.CorrelationId ?? messageId,
            CausationId = context.CausationId,
            ConversationId = context.ConversationId,
            SentAt = now,
            ExpiresAt = context.TimeToLive is { } ttl ? now.Add(ttl) : null,
            SourceService = sourceService,
            DestinationService = destinationService,
            ContentType = serializer.ContentType,
            Headers = headers,
            Payload = serializer.SerializePayload(message, message.GetType()),
        };
    }
}
