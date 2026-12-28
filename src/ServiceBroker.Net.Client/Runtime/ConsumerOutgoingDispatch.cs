using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Shared sink-vs-buffer and future-schedule dispatch routing for consumer-scoped outgoing sends and publishes
/// (<see cref="ClientConsumeContext{TMessage}"/> and <see cref="BufferedSendEndpoint"/>).
/// </summary>
internal static class ConsumerOutgoingDispatch
{
    public static Task DispatchAsync(
        PreparedOutgoingMessage prepared,
        BrokerOutgoingOperationKind operationKind,
        string endpointName,
        AtomicOutgoingBuffer buffer,
        ConsumeContextAccessor? accessor,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        ScheduleDelayPolicy.ValidateOptionalScheduleTokenId(prepared.Context.ScheduleTokenId);
        Guid? tokenId = null;
        DateTimeOffset? scheduledUtc = null;

        if (prepared.Context.ScheduledEnqueueTime is { } rawScheduled)
        {
            ScheduleDelayPolicy.ValidateAndClassify(rawScheduled, timeProvider, out DateTimeOffset classifiedUtc, out bool isFuture);
            if (isFuture)
            {
                tokenId = ScheduleDelayPolicy.ResolveScheduleTokenId(prepared.Context.ScheduleTokenId);
                scheduledUtc = classifiedUtc;
            }
        }

        return CaptureOrBufferAsync(
            prepared,
            operationKind,
            endpointName,
            buffer,
            accessor,
            tokenId,
            scheduledUtc,
            cancellationToken);
    }

    public static async Task<ScheduledMessageHandle> DispatchScheduledAsync(
        PreparedOutgoingMessage prepared,
        BrokerOutgoingOperationKind operationKind,
        string endpointName,
        AtomicOutgoingBuffer buffer,
        ConsumeContextAccessor? accessor,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        DateTimeOffset nowUtc = ScheduleDelayPolicy.ClassifyOptional(
            prepared.Context.ScheduledEnqueueTime,
            timeProvider,
            out DateTimeOffset scheduledUtc,
            out bool isFuture);

        Guid tokenId = ScheduleDelayPolicy.ResolveScheduleTokenId(prepared.Context.ScheduleTokenId);
        await CaptureOrBufferAsync(
            prepared,
            operationKind,
            endpointName,
            buffer,
            accessor,
            isFuture ? tokenId : null,
            isFuture ? scheduledUtc : null,
            cancellationToken).ConfigureAwait(false);

        return new ScheduledMessageHandle(tokenId, prepared.Envelope.MessageId, isFuture ? scheduledUtc : nowUtc);
    }

    private static Task CaptureOrBufferAsync(
        PreparedOutgoingMessage prepared,
        BrokerOutgoingOperationKind operationKind,
        string endpointName,
        AtomicOutgoingBuffer buffer,
        ConsumeContextAccessor? accessor,
        Guid? scheduleTokenId,
        DateTimeOffset? scheduledEnqueueTimeUtc,
        CancellationToken cancellationToken)
    {
        if (accessor?.CurrentSink is { } sink)
        {
            return sink.CaptureAsync(
                prepared.ToPreparedOutgoingEnvelope(
                    operationKind,
                    endpointName,
                    scheduleTokenId,
                    scheduledEnqueueTimeUtc),
                cancellationToken).AsTask();
        }

        var outgoing = new OutgoingTransportMessage(
            endpointName,
            prepared.Context.PartitionKey,
            prepared.Envelope.MessageTypes,
            prepared.EnvelopeBytes,
            prepared.Envelope.RoutingKey);

        if (scheduleTokenId is { } tokenId && scheduledEnqueueTimeUtc is { } scheduledUtc)
        {
            ScheduledTransportOperationKind transportKind = operationKind == BrokerOutgoingOperationKind.Send
                ? ScheduledTransportOperationKind.Send
                : ScheduledTransportOperationKind.Publish;
            buffer.AddScheduled(new ScheduledTransportMessage(tokenId, transportKind, outgoing, scheduledUtc));
            return Task.CompletedTask;
        }

        if (operationKind == BrokerOutgoingOperationKind.Send)
        {
            buffer.AddSend(outgoing);
        }
        else
        {
            buffer.AddPublish(outgoing);
        }

        return Task.CompletedTask;
    }
}
