using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Default singleton <see cref="IBrokerEnvelopePreparer"/> executing <see cref="OutgoingMessagePipeline"/>
/// and forwarding surviving pre-serialized envelopes to an <see cref="IBrokerOutgoingSink"/> without calling gRPC.
/// </summary>
internal sealed class BrokerEnvelopePreparer(OutgoingMessagePipeline pipeline) : IBrokerEnvelopePreparer
{
    private readonly OutgoingMessagePipeline _pipeline = pipeline ?? throw new ArgumentNullException(nameof(pipeline));

    public Task PrepareSendAsync<TMessage>(
        string endpointName,
        TMessage message,
        Action<SendContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(sink);

        var sendContext = new SendContext<TMessage>(message);
        configure?.Invoke(sendContext);

        return _pipeline.ExecuteSingleAsync(
            message,
            sendContext,
            OutgoingDispatchSpec.Send(endpointName, activeScopeProvider),
            (Sink: sink, EndpointName: endpointName),
            static async (prepared, state, ct) =>
            {
                PreparedOutgoingEnvelope envelope = prepared.ToPreparedOutgoingEnvelope(
                    BrokerOutgoingOperationKind.Send,
                    state.EndpointName);
                await state.Sink.CaptureAsync(envelope, ct).ConfigureAwait(false);
            },
            cancellationToken);
    }

    public async Task PrepareSendBatchAsync<TMessage>(
        string endpointName,
        IEnumerable<TMessage> messages,
        Action<SendContext<TMessage>>? configureEach,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(sink);

        foreach (TMessage message in messages)
        {
            await PrepareSendAsync(
                endpointName,
                message,
                configureEach,
                activeScopeProvider,
                sink,
                cancellationToken).ConfigureAwait(false);
        }
    }

    public Task PreparePublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(sink);

        var publishContext = new PublishContext<TMessage>(message);
        configure?.Invoke(publishContext);

        return _pipeline.ExecuteSingleAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(activeScopeProvider),
            sink,
            static async (prepared, targetSink, ct) =>
            {
                PreparedOutgoingEnvelope envelope = prepared.ToPreparedOutgoingEnvelope(
                    BrokerOutgoingOperationKind.Publish,
                    string.Empty);
                await targetSink.CaptureAsync(envelope, ct).ConfigureAwait(false);
            },
            cancellationToken);
    }

    public async Task PreparePublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(sink);

        foreach (TMessage message in messages)
        {
            await PreparePublishAsync(
                message,
                configureEach,
                activeScopeProvider,
                sink,
                cancellationToken).ConfigureAwait(false);
        }
    }
}
