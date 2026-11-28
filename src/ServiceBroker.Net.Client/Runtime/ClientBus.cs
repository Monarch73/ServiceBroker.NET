using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton root <see cref="IBus"/> implementation executing outgoing filter pipelines and transmitting over <see cref="IBrokerGrpcTransport"/>.
/// </summary>
internal sealed class ClientBus : IBus
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IBrokerGrpcTransport _transport;
    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;

    public ClientBus(
        IServiceScopeFactory scopeFactory,
        IBrokerGrpcTransport transport,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider? timeProvider = null)
    {
        _scopeFactory = scopeFactory;
        _transport = transport;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return ValueTask.FromResult<ISendEndpoint>(new GrpcSendEndpoint(
            endpointName,
            _scopeFactory,
            _transport,
            _config,
            _registry,
            _serializer,
            _timeProvider));
    }

    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
        PublishInternalAsync(message, configure: null, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return PublishInternalAsync(message, configure, cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class =>
        throw new NotSupportedException("PublishBatchAsync is scheduled for Phase 8.");

    public IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null) where TRequest : class =>
        new ClientRequestClient<TRequest>(
            destinationEndpoint,
            timeout,
            _scopeFactory,
            _transport,
            _config,
            _registry,
            _serializer,
            _timeProvider);

    private async Task PublishInternalAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>>? configure,
        CancellationToken cancellationToken) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        var publishContext = new PublishContext<TMessage>(message);
        configure?.Invoke(publishContext);

        await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
        await FilterPipelineExecutor.ExecutePublishFiltersAsync(
            scope.ServiceProvider,
            _config.GlobalPublishFilterTypes,
            publishContext,
            async (ctx, ct) =>
            {
                MessageEnvelope envelope = EnvelopeFactory.Create(
                    message,
                    _registry,
                    _serializer,
                    _config.Options.ApplicationName,
                    destinationService: null,
                    ctx,
                    _timeProvider);

                ReadOnlyMemory<byte> bytes = _serializer.SerializeEnvelope(envelope);
                await _transport.PublishAsync(
                    new OutgoingTransportMessage(string.Empty, ctx.PartitionKey, envelope.MessageTypes, bytes),
                    ct).ConfigureAwait(false);
            },
            cancellationToken).ConfigureAwait(false);
    }

    private sealed class GrpcSendEndpoint(
        string endpointName,
        IServiceScopeFactory scopeFactory,
        IBrokerGrpcTransport transport,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider) : ISendEndpoint
    {
        public string EndpointName => endpointName;

        public Task SendAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
            SendInternalAsync(message, configure: null, cancellationToken);

        public Task SendAsync<TMessage>(TMessage message, Action<SendContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
        {
            ArgumentNullException.ThrowIfNull(configure);
            return SendInternalAsync(message, configure, cancellationToken);
        }

        public Task SendBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<SendContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class =>
            throw new NotSupportedException("SendBatchAsync is scheduled for Phase 8.");

        private async Task SendInternalAsync<TMessage>(
            TMessage message,
            Action<SendContext<TMessage>>? configure,
            CancellationToken cancellationToken) where TMessage : class
        {
            ArgumentNullException.ThrowIfNull(message);
            var sendContext = new SendContext<TMessage>(message);
            configure?.Invoke(sendContext);

            await using AsyncServiceScope scope = scopeFactory.CreateAsyncScope();
            await FilterPipelineExecutor.ExecuteSendFiltersAsync(
                scope.ServiceProvider,
                config.GlobalSendFilterTypes,
                sendContext,
                async (ctx, ct) =>
                {
                    MessageEnvelope envelope = EnvelopeFactory.Create(
                        message,
                        registry,
                        serializer,
                        config.Options.ApplicationName,
                        destinationService: null,
                        ctx,
                        timeProvider);

                    ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);
                    await transport.SendAsync(
                        new OutgoingTransportMessage(endpointName, ctx.PartitionKey, envelope.MessageTypes, bytes),
                        ct).ConfigureAwait(false);
                },
                cancellationToken).ConfigureAwait(false);
        }
    }
}

/// <summary>
/// Scoped <see cref="ISendEndpointProvider"/> delegating to the active <see cref="ConsumeContext"/> when inside a consumer scope,
/// or to <see cref="IBus"/> outside a consumer scope (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ScopedSendEndpointProvider(ConsumeContextAccessor accessor, IBus bus) : ISendEndpointProvider
{
    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
        accessor.Current is not null
            ? accessor.Current.GetSendEndpointAsync(endpointName, cancellationToken)
            : bus.GetSendEndpointAsync(endpointName, cancellationToken);
}

/// <summary>
/// Scoped <see cref="IPublishEndpoint"/> delegating to the active <see cref="ConsumeContext"/> when inside a consumer scope,
/// or to <see cref="IBus"/> outside a consumer scope (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ScopedPublishEndpoint(ConsumeContextAccessor accessor, IBus bus) : IPublishEndpoint
{
    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
        accessor.Current is not null
            ? accessor.Current.PublishAsync(message, cancellationToken)
            : bus.PublishAsync(message, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class =>
        accessor.Current is not null
            ? accessor.Current.PublishAsync(message, configure, cancellationToken)
            : bus.PublishAsync(message, configure, cancellationToken);

    public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class =>
        accessor.Current is not null
            ? accessor.Current.PublishBatchAsync(messages, configureEach, cancellationToken)
            : bus.PublishBatchAsync(messages, configureEach, cancellationToken);
}
