using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton <see cref="IScopedClientDispatcher"/> executing outgoing send/publish filter pipelines
/// against an explicit <see cref="IServiceProvider"/> scope or a fresh scope when none is active.
/// </summary>
internal sealed class OutgoingMessageDispatcher : IScopedClientDispatcher
{
    private readonly IBrokerGrpcTransport _transport;
    private readonly OutgoingMessagePipeline _pipeline;

    public OutgoingMessageDispatcher(
        IBrokerGrpcTransport transport,
        OutgoingMessagePipeline pipeline)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(pipeline);

        _transport = transport;
        _pipeline = pipeline;
    }

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return ValueTask.FromResult<ISendEndpoint>(new BrokerSendEndpoint(
            endpointName,
            _transport,
            _pipeline,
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

        return _pipeline.ExecuteSingleAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(activeScopeProvider),
            _transport,
            static async (prepared, transport, ct) =>
            {
                await transport.PublishAsync(
                    new OutgoingTransportMessage(
                        string.Empty,
                        prepared.Context.PartitionKey,
                        prepared.Envelope.MessageTypes,
                        prepared.EnvelopeBytes),
                    ct).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessagePublished(prepared.Envelope.MessageType, ServiceBrokerDiagnostics.Components.Client);
            },
            cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        Func<TMessage, SendContext> createContext = configureEach is null
            ? static message => new PublishContext<TMessage>(message)
            : message =>
            {
                var publishContext = new PublishContext<TMessage>(message);
                configureEach(publishContext);
                return publishContext;
            };

        return _pipeline.ExecuteBatchAsync(
            messages,
            createContext,
            OutgoingDispatchKind.Publish,
            ServiceBrokerDiagnostics.Operations.Publish,
            endpointName: string.Empty,
            activeScopeProvider,
            _transport,
            static async (outgoing, publishedMessageTypes, transport, ct) =>
            {
                await transport.PublishBatchAsync(outgoing, ct).ConfigureAwait(false);

                foreach (string msgType in publishedMessageTypes)
                {
                    ServiceBrokerMetrics.RecordMessagePublished(msgType, ServiceBrokerDiagnostics.Components.Client);
                }
            },
            cancellationToken);
    }
}
