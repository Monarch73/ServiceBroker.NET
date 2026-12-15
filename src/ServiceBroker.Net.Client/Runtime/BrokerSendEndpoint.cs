using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// <see cref="ISendEndpoint"/> transmitting point-to-point messages over <see cref="IBrokerGrpcTransport"/>
/// via <see cref="OutgoingMessagePipeline"/>.
/// </summary>
internal sealed class BrokerSendEndpoint : ISendEndpoint
{
    private readonly string _endpointName;
    private readonly IBrokerGrpcTransport _transport;
    private readonly OutgoingMessagePipeline _pipeline;
    private readonly IServiceProvider? _activeScopeProvider;

    public BrokerSendEndpoint(
        string endpointName,
        IBrokerGrpcTransport transport,
        OutgoingMessagePipeline pipeline,
        IServiceProvider? activeScopeProvider = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(pipeline);

        _endpointName = endpointName;
        _transport = transport;
        _pipeline = pipeline;
        _activeScopeProvider = activeScopeProvider;
    }

    public string EndpointName => _endpointName;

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
        CancellationToken cancellationToken = default) where TMessage : class
    {
        Func<TMessage, SendContext> createContext = configureEach is null
            ? static message => new SendContext<TMessage>(message)
            : message =>
            {
                var sendContext = new SendContext<TMessage>(message);
                configureEach(sendContext);
                return sendContext;
            };

        return _pipeline.ExecuteBatchAsync(
            messages,
            createContext,
            OutgoingDispatchKind.Send,
            ServiceBrokerDiagnostics.Operations.Send,
            _endpointName,
            _activeScopeProvider,
            (Transport: _transport, EndpointName: _endpointName),
            static async (outgoing, _, state, ct) =>
            {
                await state.Transport.SendBatchAsync(outgoing, ct).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessageSent(state.EndpointName, ServiceBrokerDiagnostics.Components.Client, outgoing.Count);
            },
            cancellationToken);
    }

    private Task SendInternalAsync<TMessage>(
        TMessage message,
        Action<SendContext<TMessage>>? configure,
        CancellationToken cancellationToken) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        var sendContext = new SendContext<TMessage>(message);
        configure?.Invoke(sendContext);

        return _pipeline.ExecuteSingleAsync(
            message,
            sendContext,
            OutgoingDispatchSpec.Send(_endpointName, _activeScopeProvider),
            (Transport: _transport, EndpointName: _endpointName),
            static async (prepared, state, ct) =>
            {
                await state.Transport.SendAsync(
                    new OutgoingTransportMessage(
                        state.EndpointName,
                        prepared.Context.PartitionKey,
                        prepared.Envelope.MessageTypes,
                        prepared.EnvelopeBytes),
                    ct).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessageSent(state.EndpointName, ServiceBrokerDiagnostics.Components.Client);
            },
            cancellationToken);
    }
}
