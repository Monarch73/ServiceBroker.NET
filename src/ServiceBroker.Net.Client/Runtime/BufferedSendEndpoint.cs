using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Buffers downstream <c>SendAsync</c> / <c>SendBatchAsync</c> operations inside an active consume attempt
/// so they commit atomically with the incoming delivery <c>ACK</c> (<c>FR-014</c>, <c>FR-030</c>, <c>FR-047</c>).
/// </summary>
internal sealed class BufferedSendEndpoint(
    string endpointName,
    ConsumeContext incomingContext,
    IServiceProvider scopedProvider,
    ClientConfigurationSnapshot config,
    MessageTypeRegistry registry,
    IMessageSerializer serializer,
    TimeProvider timeProvider,
    AtomicOutgoingBuffer outgoingBuffer) : ISendEndpoint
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
                outgoingBuffer.AddSend(new OutgoingTransportMessage(
                    endpointName,
                    ctx.PartitionKey,
                    envelope.MessageTypes,
                    bytes));

                return Task.CompletedTask;
            },
            cancellationToken);
    }
}
