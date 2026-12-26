using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Default singleton <see cref="IBrokerEnvelopePreparer"/> executing <see cref="OutgoingMessagePipeline"/>
/// and forwarding surviving pre-serialized envelopes to an <see cref="IBrokerOutgoingSink"/> without calling gRPC.
/// </summary>
internal sealed class BrokerEnvelopePreparer(
    OutgoingMessagePipeline pipeline,
    TimeProvider? timeProvider = null) : IBrokerEnvelopePreparer
{
    private readonly OutgoingMessagePipeline _pipeline = pipeline ?? throw new ArgumentNullException(nameof(pipeline));
    private readonly TimeProvider _timeProvider = timeProvider ?? pipeline.TimeProvider;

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

        ValidateOptionalSchedule(sendContext.ScheduledEnqueueTime);

        return _pipeline.ExecuteSingleAsync(
            message,
            sendContext,
            OutgoingDispatchSpec.Send(endpointName, activeScopeProvider),
            (Sink: sink, EndpointName: endpointName, TimeProvider: _timeProvider),
            static (prepared, state, ct) =>
                CaptureAsync(prepared, BrokerOutgoingOperationKind.Send, state.EndpointName, state.Sink, state.TimeProvider, ct),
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

        ValidateOptionalSchedule(publishContext.ScheduledEnqueueTime);

        return _pipeline.ExecuteSingleAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(activeScopeProvider),
            (Sink: sink, TimeProvider: _timeProvider),
            static (prepared, state, ct) =>
                CaptureAsync(prepared, BrokerOutgoingOperationKind.Publish, string.Empty, state.Sink, state.TimeProvider, ct),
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

    public Task<ScheduledMessageHandle> PrepareScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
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

        ScheduleDelayPolicy.ValidateAndClassify(scheduledEnqueueTime, _timeProvider, out DateTimeOffset validatedUtc, out _);

        var sendContext = new SendContext<TMessage>(message)
        {
            ScheduledEnqueueTime = validatedUtc,
        };
        configure?.Invoke(sendContext);

        return _pipeline.ExecuteSingleWithResultAsync(
            message,
            sendContext,
            OutgoingDispatchSpec.Send(endpointName, activeScopeProvider),
            (Sink: sink, EndpointName: endpointName, TimeProvider: _timeProvider),
            static (prepared, state, ct) =>
                CaptureScheduledAsync(prepared, BrokerOutgoingOperationKind.Send, state.EndpointName, state.Sink, state.TimeProvider, ct),
            OutgoingMessagePipeline.ScheduleSendShortCircuitMessage,
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> PrepareSchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(sink);

        ScheduleDelayPolicy.ValidateAndClassify(scheduledEnqueueTime, _timeProvider, out DateTimeOffset validatedUtc, out _);

        var publishContext = new PublishContext<TMessage>(message)
        {
            ScheduledEnqueueTime = validatedUtc,
        };
        configure?.Invoke(publishContext);

        return _pipeline.ExecuteSingleWithResultAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(activeScopeProvider),
            (Sink: sink, TimeProvider: _timeProvider),
            static (prepared, state, ct) =>
                CaptureScheduledAsync(prepared, BrokerOutgoingOperationKind.Publish, string.Empty, state.Sink, state.TimeProvider, ct),
            OutgoingMessagePipeline.SchedulePublishShortCircuitMessage,
            cancellationToken);
    }

    private void ValidateOptionalSchedule(DateTimeOffset? scheduledEnqueueTime)
    {
        if (scheduledEnqueueTime is { } rawScheduled)
        {
            ScheduleDelayPolicy.ValidateAndClassify(rawScheduled, _timeProvider, out _, out _);
        }
    }

    private static Task CaptureAsync(
        PreparedOutgoingMessage prepared,
        BrokerOutgoingOperationKind operationKind,
        string endpointName,
        IBrokerOutgoingSink sink,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        ScheduleDelayPolicy.ValidateOptionalScheduleTokenId(prepared.Context.ScheduleTokenId);
        ScheduleDelayPolicy.ClassifyOptional(
            prepared.Context.ScheduledEnqueueTime,
            timeProvider,
            out DateTimeOffset scheduledUtc,
            out bool isFuture);

        Guid? scheduleTokenId = isFuture ? ScheduleDelayPolicy.ResolveScheduleTokenId(prepared.Context.ScheduleTokenId) : null;
        DateTimeOffset? scheduledEnqueueTimeUtc = isFuture ? scheduledUtc : null;

        PreparedOutgoingEnvelope envelope = prepared.ToPreparedOutgoingEnvelope(
            operationKind,
            endpointName,
            scheduleTokenId,
            scheduledEnqueueTimeUtc);
        return sink.CaptureAsync(envelope, cancellationToken).AsTask();
    }

    private static async Task<ScheduledMessageHandle> CaptureScheduledAsync(
        PreparedOutgoingMessage prepared,
        BrokerOutgoingOperationKind operationKind,
        string endpointName,
        IBrokerOutgoingSink sink,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        DateTimeOffset nowUtc = ScheduleDelayPolicy.ClassifyOptional(
            prepared.Context.ScheduledEnqueueTime,
            timeProvider,
            out DateTimeOffset scheduledUtc,
            out bool isFuture);

        Guid tokenId = ScheduleDelayPolicy.ResolveScheduleTokenId(prepared.Context.ScheduleTokenId);
        PreparedOutgoingEnvelope envelope = prepared.ToPreparedOutgoingEnvelope(
            operationKind,
            endpointName,
            isFuture ? tokenId : null,
            isFuture ? scheduledUtc : null);
        await sink.CaptureAsync(envelope, cancellationToken).ConfigureAwait(false);

        return new ScheduledMessageHandle(tokenId, prepared.Envelope.MessageId, isFuture ? scheduledUtc : nowUtc);
    }
}
