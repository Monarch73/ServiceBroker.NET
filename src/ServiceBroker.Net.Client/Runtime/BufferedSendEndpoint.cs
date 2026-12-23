using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Buffers downstream <c>SendAsync</c> / <c>SendBatchAsync</c> operations inside an active consume attempt
/// so they commit atomically with the incoming delivery <c>ACK</c> (<c>FR-014</c>, <c>FR-030</c>, <c>FR-047</c>).
/// </summary>
internal sealed class BufferedSendEndpoint : ISendEndpoint
{
    private readonly string _endpointName;
    private readonly ConsumeContext _incomingContext;
    private readonly IServiceProvider _scopedProvider;
    private readonly OutgoingMessagePipeline _pipeline;
    private readonly AtomicOutgoingBuffer _outgoingBuffer;
    private readonly ConsumeContextAccessor? _accessor;

    public BufferedSendEndpoint(
        string endpointName,
        ConsumeContext incomingContext,
        IServiceProvider scopedProvider,
        OutgoingMessagePipeline pipeline,
        AtomicOutgoingBuffer outgoingBuffer,
        ConsumeContextAccessor? accessor = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(incomingContext);
        ArgumentNullException.ThrowIfNull(scopedProvider);
        ArgumentNullException.ThrowIfNull(pipeline);
        ArgumentNullException.ThrowIfNull(outgoingBuffer);

        _endpointName = endpointName;
        _incomingContext = incomingContext;
        _scopedProvider = scopedProvider;
        _pipeline = pipeline;
        _outgoingBuffer = outgoingBuffer;
        _accessor = accessor ?? scopedProvider.GetService(typeof(ConsumeContextAccessor)) as ConsumeContextAccessor;
    }

    public string EndpointName => _endpointName;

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
        OutgoingMessagePipeline.ApplyAmbientCorrelation(sendContext, _incomingContext);
        configure?.Invoke(sendContext);

        return _pipeline.ExecuteSingleAsync(
            message,
            sendContext,
            OutgoingDispatchSpec.Send(_endpointName, _scopedProvider),
            (Buffer: _outgoingBuffer, EndpointName: _endpointName, Accessor: _accessor),
            static async (prepared, state, ct) =>
            {
                if (state.Accessor?.CurrentSink is { } sink)
                {
                    await sink.CaptureAsync(
                        prepared.ToPreparedOutgoingEnvelope(BrokerOutgoingOperationKind.Send, state.EndpointName),
                        ct).ConfigureAwait(false);
                    return;
                }

                state.Buffer.AddSend(new OutgoingTransportMessage(
                    state.EndpointName,
                    prepared.Context.PartitionKey,
                    prepared.Envelope.MessageTypes,
                    prepared.EnvelopeBytes));
            },
            cancellationToken);
    }
}
