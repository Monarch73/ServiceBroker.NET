using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// <see cref="ISendEndpoint"/> transmitting point-to-point messages over <see cref="IBrokerGrpcTransport"/>
/// via <see cref="OutgoingMessagePipeline"/>.
/// </summary>
internal sealed class GrpcSendEndpoint(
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
