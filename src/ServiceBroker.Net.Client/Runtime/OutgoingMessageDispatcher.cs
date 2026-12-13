using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton <see cref="IScopedClientDispatcher"/> executing outgoing send/publish filter pipelines
/// against an explicit <see cref="IServiceProvider"/> scope or a fresh scope when none is active.
/// </summary>
internal sealed class OutgoingMessageDispatcher(
    IServiceScopeFactory scopeFactory,
    IBrokerGrpcTransport transport,
    ClientConfigurationSnapshot config,
    MessageTypeRegistry registry,
    IMessageSerializer serializer,
    TimeProvider? timeProvider = null) : IScopedClientDispatcher
{
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return ValueTask.FromResult<ISendEndpoint>(new GrpcSendEndpoint(
            endpointName,
            scopeFactory,
            transport,
            config,
            registry,
            serializer,
            _timeProvider,
            activeScopeProvider));
    }

    public Task PublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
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
            scopeFactory,
            config,
            registry,
            serializer,
            _timeProvider,
            async (envelope, bytes, _, ctx, ct) =>
            {
                await transport.PublishAsync(
                    new OutgoingTransportMessage(string.Empty, ctx.PartitionKey, envelope.MessageTypes, bytes),
                    ct).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessagePublished(envelope.MessageType, ServiceBrokerDiagnostics.Components.Client);
            },
            cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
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
            scopeFactory,
            config,
            registry,
            serializer,
            _timeProvider,
            async (outgoing, publishedMessageTypes, ct) =>
            {
                await transport.PublishBatchAsync(outgoing, ct).ConfigureAwait(false);

                foreach (string msgType in publishedMessageTypes)
                {
                    ServiceBrokerMetrics.RecordMessagePublished(msgType, ServiceBrokerDiagnostics.Components.Client);
                }
            },
            cancellationToken);
}
