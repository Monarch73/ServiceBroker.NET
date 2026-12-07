using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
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

    public async Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(messages);

        var outgoing = new List<OutgoingTransportMessage>();
        var publishedMessageTypes = new List<string>();
        long totalBytes = 0;

        RegisteredMessageType batchReg = _registry.Register<TMessage>();
        using Activity? batchActivity = ServiceBrokerDiagnostics.StartClientProduceActivity(
            "publish",
            batchReg.PrimaryUrn,
            Guid.CreateVersion7(),
            batchReg.PrimaryUrn);

        try
        {
            await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
            foreach (TMessage message in messages)
            {
                ArgumentNullException.ThrowIfNull(message);
                var publishContext = new PublishContext<TMessage>(message);
                configureEach?.Invoke(publishContext);

                await FilterPipelineExecutor.ExecutePublishFiltersAsync(
                    scope.ServiceProvider,
                    _config.GlobalPublishFilterTypes,
                    publishContext,
                    (ctx, _) =>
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
                        totalBytes += bytes.Length;
                        if (totalBytes > _config.Options.MaxBatchPayloadBytes)
                        {
                            throw new MessageTooLargeException(
                                totalBytes > int.MaxValue ? int.MaxValue : (int)totalBytes,
                                _config.Options.MaxBatchPayloadBytes);
                        }

                        outgoing.Add(new OutgoingTransportMessage(string.Empty, ctx.PartitionKey, envelope.MessageTypes, bytes));
                        publishedMessageTypes.Add(envelope.MessageType);
                        return Task.CompletedTask;
                    },
                    cancellationToken).ConfigureAwait(false);
            }

            if (outgoing.Count > 0)
            {
                batchActivity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, totalBytes);
                batchActivity?.SetTag("messaging.batch.message_count", outgoing.Count);
                await _transport.PublishBatchAsync(outgoing, cancellationToken).ConfigureAwait(false);

                foreach (string msgType in publishedMessageTypes)
                {
                    ServiceBrokerMetrics.RecordMessagePublished(msgType, "client");
                }
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            ServiceBrokerDiagnostics.RecordException(batchActivity, ex);
            throw;
        }
    }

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
                RegisteredMessageType reg = _registry.Register(message.GetType());
                using Activity? activity = ServiceBrokerDiagnostics.StartClientProduceActivity(
                    "publish",
                    reg.PrimaryUrn,
                    ctx.MessageId,
                    reg.PrimaryUrn,
                    ctx.CorrelationId,
                    ctx.ConversationId);

                try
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
                    activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, bytes.Length);
                    await _transport.PublishAsync(
                        new OutgoingTransportMessage(string.Empty, ctx.PartitionKey, envelope.MessageTypes, bytes),
                        ct).ConfigureAwait(false);
                    ServiceBrokerMetrics.RecordMessagePublished(envelope.MessageType, "client");
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    ServiceBrokerDiagnostics.RecordException(activity, ex);
                    throw;
                }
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

        public async Task SendBatchAsync<TMessage>(
            IEnumerable<TMessage> messages,
            Action<SendContext<TMessage>>? configureEach = null,
            CancellationToken cancellationToken = default) where TMessage : class
        {
            ArgumentNullException.ThrowIfNull(messages);

            var outgoing = new List<OutgoingTransportMessage>();
            long totalBytes = 0;

            RegisteredMessageType batchReg = registry.Register<TMessage>();
            using Activity? batchActivity = ServiceBrokerDiagnostics.StartClientProduceActivity(
                "send",
                endpointName,
                Guid.CreateVersion7(),
                batchReg.PrimaryUrn);

            try
            {
                await using AsyncServiceScope scope = scopeFactory.CreateAsyncScope();
                foreach (TMessage message in messages)
                {
                    ArgumentNullException.ThrowIfNull(message);
                    var sendContext = new SendContext<TMessage>(message);
                    configureEach?.Invoke(sendContext);

                    await FilterPipelineExecutor.ExecuteSendFiltersAsync(
                        scope.ServiceProvider,
                        config.GlobalSendFilterTypes,
                        sendContext,
                        (ctx, _) =>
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
                            totalBytes += bytes.Length;
                            if (totalBytes > config.Options.MaxBatchPayloadBytes)
                            {
                                throw new MessageTooLargeException(
                                    totalBytes > int.MaxValue ? int.MaxValue : (int)totalBytes,
                                    config.Options.MaxBatchPayloadBytes);
                            }

                            outgoing.Add(new OutgoingTransportMessage(endpointName, ctx.PartitionKey, envelope.MessageTypes, bytes));
                            return Task.CompletedTask;
                        },
                        cancellationToken).ConfigureAwait(false);
                }

                if (outgoing.Count > 0)
                {
                    batchActivity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, totalBytes);
                    batchActivity?.SetTag("messaging.batch.message_count", outgoing.Count);
                    await transport.SendBatchAsync(outgoing, cancellationToken).ConfigureAwait(false);
                    ServiceBrokerMetrics.RecordMessageSent(endpointName, "client", outgoing.Count);
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                ServiceBrokerDiagnostics.RecordException(batchActivity, ex);
                throw;
            }
        }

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
                    RegisteredMessageType reg = registry.Register(message.GetType());
                    using Activity? activity = ServiceBrokerDiagnostics.StartClientProduceActivity(
                        "send",
                        endpointName,
                        ctx.MessageId,
                        reg.PrimaryUrn,
                        ctx.CorrelationId,
                        ctx.ConversationId);

                    try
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
                        activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, bytes.Length);
                        await transport.SendAsync(
                            new OutgoingTransportMessage(endpointName, ctx.PartitionKey, envelope.MessageTypes, bytes),
                            ct).ConfigureAwait(false);
                        ServiceBrokerMetrics.RecordMessageSent(endpointName, "client");
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException)
                    {
                        ServiceBrokerDiagnostics.RecordException(activity, ex);
                        throw;
                    }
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
