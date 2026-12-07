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

    private async Task PublishBatchInternalAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach,
        IServiceProvider? activeScopeProvider,
        CancellationToken cancellationToken) where TMessage : class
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
            await using FilterExecutionScope filterScope = FilterExecutionScope.Enter(activeScopeProvider, _scopeFactory);
            foreach (TMessage message in messages)
            {
                ArgumentNullException.ThrowIfNull(message);
                var publishContext = new PublishContext<TMessage>(message);
                configureEach?.Invoke(publishContext);

                await FilterPipelineExecutor.ExecutePublishFiltersAsync(
                    filterScope.ServiceProvider,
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
        IServiceProvider? activeScopeProvider,
        CancellationToken cancellationToken) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        var publishContext = new PublishContext<TMessage>(message);
        configure?.Invoke(publishContext);

        await using FilterExecutionScope filterScope = FilterExecutionScope.Enter(activeScopeProvider, _scopeFactory);
        await FilterPipelineExecutor.ExecutePublishFiltersAsync(
            filterScope.ServiceProvider,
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
                await using FilterExecutionScope filterScope = FilterExecutionScope.Enter(activeScopeProvider, scopeFactory);
                foreach (TMessage message in messages)
                {
                    ArgumentNullException.ThrowIfNull(message);
                    var sendContext = new SendContext<TMessage>(message);
                    configureEach?.Invoke(sendContext);

                    await FilterPipelineExecutor.ExecuteSendFiltersAsync(
                        filterScope.ServiceProvider,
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

            await using FilterExecutionScope filterScope = FilterExecutionScope.Enter(activeScopeProvider, scopeFactory);
            await FilterPipelineExecutor.ExecuteSendFiltersAsync(
                filterScope.ServiceProvider,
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
/// Resolves filter services from an active DI scope when present, creating a short-lived
/// <see cref="AsyncServiceScope"/> only for root <see cref="IBus"/> calls outside any scope.
/// </summary>
internal readonly struct FilterExecutionScope(IServiceProvider serviceProvider, AsyncServiceScope? ownedScope)
    : IAsyncDisposable
{
    public IServiceProvider ServiceProvider => serviceProvider;

    public static FilterExecutionScope Enter(IServiceProvider? activeScopeProvider, IServiceScopeFactory scopeFactory)
    {
        if (activeScopeProvider is not null)
        {
            return new FilterExecutionScope(activeScopeProvider, ownedScope: null);
        }

        AsyncServiceScope scope = scopeFactory.CreateAsyncScope();
        return new FilterExecutionScope(scope.ServiceProvider, scope);
    }

    public ValueTask DisposeAsync() =>
        ownedScope is { } scope ? scope.DisposeAsync() : ValueTask.CompletedTask;
}

/// <summary>
/// Scoped <see cref="ISendEndpointProvider"/> delegating to the active <see cref="ConsumeContext"/> when inside a consumer scope,
/// or preserving <paramref name="scopedProvider"/> when invoked outside a consumer scope (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ScopedSendEndpointProvider(
    IServiceProvider scopedProvider,
    ConsumeContextAccessor accessor,
    IBus bus) : ISendEndpointProvider
{
    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default)
    {
        if (accessor.Current is not null)
        {
            return accessor.Current.GetSendEndpointAsync(endpointName, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.GetSendEndpointForScopeAsync(endpointName, scopedProvider, cancellationToken)
            : bus.GetSendEndpointAsync(endpointName, cancellationToken);
    }
}

/// <summary>
/// Scoped <see cref="IPublishEndpoint"/> delegating to the active <see cref="ConsumeContext"/> when inside a consumer scope,
/// or preserving <paramref name="scopedProvider"/> when invoked outside a consumer scope (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ScopedPublishEndpoint(
    IServiceProvider scopedProvider,
    ConsumeContextAccessor accessor,
    IBus bus) : IPublishEndpoint
{
    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class
    {
        if (accessor.Current is not null)
        {
            return accessor.Current.PublishAsync(message, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.PublishForScopeAsync(message, scopedProvider, configure: null, cancellationToken)
            : bus.PublishAsync(message, cancellationToken);
    }

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);

        if (accessor.Current is not null)
        {
            return accessor.Current.PublishAsync(message, configure, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.PublishForScopeAsync(message, scopedProvider, configure, cancellationToken)
            : bus.PublishAsync(message, configure, cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class
    {
        if (accessor.Current is not null)
        {
            return accessor.Current.PublishBatchAsync(messages, configureEach, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.PublishBatchForScopeAsync(messages, scopedProvider, configureEach, cancellationToken)
            : bus.PublishBatchAsync(messages, configureEach, cancellationToken);
    }
}
