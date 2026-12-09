using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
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
    private readonly MessageUpcasterPipeline? _upcasterPipeline;

    public ClientBus(
        IServiceScopeFactory scopeFactory,
        IBrokerGrpcTransport transport,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider? timeProvider = null,
        MessageUpcasterPipeline? upcasterPipeline = null)
    {
        _scopeFactory = scopeFactory;
        _transport = transport;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _upcasterPipeline = upcasterPipeline;
    }

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
        CreateSendEndpoint(endpointName, activeScopeProvider: null);

    internal ValueTask<ISendEndpoint> GetSendEndpointForScopeAsync(
        string endpointName,
        IServiceProvider activeScopeProvider,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(activeScopeProvider);
        return CreateSendEndpoint(endpointName, activeScopeProvider);
    }

    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
        PublishInternalAsync(message, configure: null, activeScopeProvider: null, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return PublishInternalAsync(message, configure, activeScopeProvider: null, cancellationToken);
    }

    internal Task PublishForScopeAsync<TMessage>(
        TMessage message,
        IServiceProvider activeScopeProvider,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(activeScopeProvider);
        return PublishInternalAsync(message, configure, activeScopeProvider, cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default) where TMessage : class =>
        PublishBatchInternalAsync(messages, configureEach, activeScopeProvider: null, cancellationToken);

    internal Task PublishBatchForScopeAsync<TMessage>(
        IEnumerable<TMessage> messages,
        IServiceProvider activeScopeProvider,
        Action<PublishContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(activeScopeProvider);
        return PublishBatchInternalAsync(messages, configureEach, activeScopeProvider, cancellationToken);
    }

    private ValueTask<ISendEndpoint> CreateSendEndpoint(string endpointName, IServiceProvider? activeScopeProvider)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return ValueTask.FromResult<ISendEndpoint>(new GrpcSendEndpoint(
            endpointName,
            _scopeFactory,
            _transport,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            activeScopeProvider));
    }

    private Task PublishBatchInternalAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach,
        IServiceProvider? activeScopeProvider,
        CancellationToken cancellationToken) where TMessage : class =>
        OutgoingMessagePipeline.ExecuteBatchAsync(
            messages,
            message =>
            {
                var publishContext = new PublishContext<TMessage>(message);
                configureEach?.Invoke(publishContext);
                return publishContext;
            },
            isPublish: true,
            ServiceBrokerDiagnostics.Operations.Publish,
            endpointName: string.Empty,
            activeScopeProvider,
            _scopeFactory,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            async (outgoing, publishedMessageTypes, ct) =>
            {
                await _transport.PublishBatchAsync(outgoing, ct).ConfigureAwait(false);

                foreach (string msgType in publishedMessageTypes)
                {
                    ServiceBrokerMetrics.RecordMessagePublished(msgType, ServiceBrokerDiagnostics.Components.Client);
                }
            },
            cancellationToken);

    public IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null) where TRequest : class
    {
        _config.RequestClients.TryGetValue(typeof(TRequest), out RequestClientRegistration? registration);
        return new ClientRequestClient<TRequest>(
            destinationEndpoint ?? registration?.DestinationEndpoint,
            timeout ?? registration?.DefaultTimeout,
            _scopeFactory,
            _transport,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            upcasterPipeline: _upcasterPipeline);
    }

    private Task PublishInternalAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        CancellationToken cancellationToken) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        var publishContext = new PublishContext<TMessage>(message);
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
            activeScopeProvider,
            _scopeFactory,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            async (envelope, bytes, _, ctx, ct) =>
            {
                await _transport.PublishAsync(
                    new OutgoingTransportMessage(string.Empty, ctx.PartitionKey, envelope.MessageTypes, bytes),
                    ct).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessagePublished(envelope.MessageType, ServiceBrokerDiagnostics.Components.Client);
            },
            cancellationToken);
    }

    private sealed class GrpcSendEndpoint(
        string endpointName,
        IServiceScopeFactory scopeFactory,
        IBrokerGrpcTransport transport,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        IServiceProvider? activeScopeProvider = null) : ISendEndpoint
    {
        public string EndpointName => endpointName;

        public Task SendAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
            SendInternalAsync(message, configure: null, cancellationToken);

        public Task SendAsync<TMessage>(TMessage message, Action<SendContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
        {
            ArgumentNullException.ThrowIfNull(configure);
            return SendInternalAsync(message, configure, cancellationToken);
        }

        public Task SendBatchAsync<TMessage>(
            IEnumerable<TMessage> messages,
            Action<SendContext<TMessage>>? configureEach = null,
            CancellationToken cancellationToken = default) where TMessage : class =>
            OutgoingMessagePipeline.ExecuteBatchAsync(
                messages,
                message =>
                {
                    var sendContext = new SendContext<TMessage>(message);
                    configureEach?.Invoke(sendContext);
                    return sendContext;
                },
                isPublish: false,
                ServiceBrokerDiagnostics.Operations.Send,
                endpointName,
                activeScopeProvider,
                scopeFactory,
                config,
                registry,
                serializer,
                timeProvider,
                async (outgoing, _, ct) =>
                {
                    await transport.SendBatchAsync(outgoing, ct).ConfigureAwait(false);
                    ServiceBrokerMetrics.RecordMessageSent(endpointName, ServiceBrokerDiagnostics.Components.Client, outgoing.Count);
                },
                cancellationToken);

        private Task SendInternalAsync<TMessage>(
            TMessage message,
            Action<SendContext<TMessage>>? configure,
            CancellationToken cancellationToken) where TMessage : class
        {
            ArgumentNullException.ThrowIfNull(message);
            var sendContext = new SendContext<TMessage>(message);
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
                activeScopeProvider,
                scopeFactory,
                config,
                registry,
                serializer,
                timeProvider,
                async (envelope, bytes, _, ctx, ct) =>
                {
                    await transport.SendAsync(
                        new OutgoingTransportMessage(endpointName, ctx.PartitionKey, envelope.MessageTypes, bytes),
                        ct).ConfigureAwait(false);
                    ServiceBrokerMetrics.RecordMessageSent(endpointName, ServiceBrokerDiagnostics.Components.Client);
                },
                cancellationToken);
        }
    }
}
