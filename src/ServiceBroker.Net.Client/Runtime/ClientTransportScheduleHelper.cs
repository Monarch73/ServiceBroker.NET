using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Shared direct-transport scheduling, batch partitioning, result mapping, and metrics recording
/// used by <see cref="OutgoingMessageDispatcher"/> and <see cref="BrokerSendEndpoint"/>.
/// </summary>
internal static class ClientTransportScheduleHelper
{
    public static async Task DispatchOrScheduleAsync(
        PreparedOutgoingMessage prepared,
        ScheduledTransportOperationKind operationKind,
        string endpointName,
        IBrokerGrpcTransport transport,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        var outgoing = new OutgoingTransportMessage(
            endpointName,
            prepared.Context.PartitionKey,
            prepared.Envelope.MessageTypes,
            prepared.EnvelopeBytes,
            prepared.Envelope.RoutingKey);

        string metricTarget = operationKind == ScheduledTransportOperationKind.Send
            ? endpointName
            : prepared.Envelope.MessageType;

        ScheduleDelayPolicy.ValidateOptionalScheduleTokenId(prepared.Context.ScheduleTokenId);
        if (prepared.Context.ScheduledEnqueueTime is { } rawScheduled)
        {
            ScheduleDelayPolicy.ValidateAndClassify(rawScheduled, timeProvider, out DateTimeOffset scheduledUtc, out bool isFuture);
            if (isFuture)
            {
                var scheduled = new ScheduledTransportMessage(
                    ScheduleDelayPolicy.ResolveScheduleTokenId(prepared.Context.ScheduleTokenId),
                    operationKind,
                    outgoing,
                    scheduledUtc);
                await transport.ScheduleMessageAsync(scheduled, cancellationToken).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessageScheduled(metricTarget, ServiceBrokerDiagnostics.Components.Client);
                return;
            }
        }

        await DispatchImmediateSingleAsync(transport, operationKind, outgoing, metricTarget, cancellationToken)
            .ConfigureAwait(false);
    }

    public static async Task<ScheduledMessageHandle> ScheduleWithHandleAsync(
        PreparedOutgoingMessage prepared,
        ScheduledTransportOperationKind operationKind,
        string endpointName,
        IBrokerGrpcTransport transport,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        DateTimeOffset nowUtc = ScheduleDelayPolicy.ClassifyOptional(
            prepared.Context.ScheduledEnqueueTime,
            timeProvider,
            out DateTimeOffset scheduledUtc,
            out bool isFuture);

        var outgoing = new OutgoingTransportMessage(
            endpointName,
            prepared.Context.PartitionKey,
            prepared.Envelope.MessageTypes,
            prepared.EnvelopeBytes,
            prepared.Envelope.RoutingKey);

        string metricTarget = operationKind == ScheduledTransportOperationKind.Send
            ? endpointName
            : prepared.Envelope.MessageType;

        Guid tokenId = ScheduleDelayPolicy.ResolveScheduleTokenId(prepared.Context.ScheduleTokenId);
        if (isFuture)
        {
            var scheduled = new ScheduledTransportMessage(
                tokenId,
                operationKind,
                outgoing,
                scheduledUtc);
            ScheduledTransportResult result = await transport.ScheduleMessageAsync(scheduled, cancellationToken)
                .ConfigureAwait(false);
            ServiceBrokerMetrics.RecordMessageScheduled(metricTarget, ServiceBrokerDiagnostics.Components.Client);
            return MapScheduledResult(result, tokenId, prepared.Envelope.MessageId);
        }

        await DispatchImmediateSingleAsync(transport, operationKind, outgoing, metricTarget, cancellationToken)
            .ConfigureAwait(false);
        return new ScheduledMessageHandle(tokenId, prepared.Envelope.MessageId, nowUtc);
    }

    public static async Task DispatchBatchAsync(
        IReadOnlyList<PreparedBatchItem> items,
        ScheduledTransportOperationKind operationKind,
        string endpointName,
        IBrokerGrpcTransport transport,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        List<OutgoingTransportMessage>? immediate = null;
        List<string>? immediatePublishTypes = null;
        List<(ScheduledTransportMessage Scheduled, string MetricTarget)>? scheduled = null;

        for (int i = 0; i < items.Count; i++)
        {
            PreparedBatchItem item = items[i];
            bool isFuture = false;
            DateTimeOffset scheduledUtc = default;

            if (item.ScheduledEnqueueTime is { } rawScheduled)
            {
                ScheduleDelayPolicy.ValidateAndClassify(rawScheduled, timeProvider, out scheduledUtc, out isFuture);
            }

            if (isFuture)
            {
                scheduled ??= [];
                string metricTarget = operationKind == ScheduledTransportOperationKind.Send
                    ? endpointName
                    : item.EnvelopeMessageType;
                scheduled.Add((
                    new ScheduledTransportMessage(
                        Guid.CreateVersion7(),
                        operationKind,
                        item.TransportMessage,
                        scheduledUtc),
                    metricTarget));
            }
            else
            {
                immediate ??= [];
                immediate.Add(item.TransportMessage);
                if (operationKind == ScheduledTransportOperationKind.Publish)
                {
                    immediatePublishTypes ??= [];
                    immediatePublishTypes.Add(item.EnvelopeMessageType);
                }
            }
        }

        if (immediate is { Count: > 0 })
        {
            await DispatchImmediateBatchAsync(
                transport,
                operationKind,
                endpointName,
                immediate,
                immediatePublishTypes,
                cancellationToken).ConfigureAwait(false);
        }

        if (scheduled is { Count: > 0 })
        {
            foreach ((ScheduledTransportMessage entry, string metricTarget) in scheduled)
            {
                await transport.ScheduleMessageAsync(entry, cancellationToken).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessageScheduled(metricTarget, ServiceBrokerDiagnostics.Components.Client);
            }
        }
    }

    private static async Task DispatchImmediateSingleAsync(
        IBrokerGrpcTransport transport,
        ScheduledTransportOperationKind operationKind,
        OutgoingTransportMessage outgoing,
        string metricTarget,
        CancellationToken cancellationToken)
    {
        if (operationKind == ScheduledTransportOperationKind.Send)
        {
            await transport.SendAsync(outgoing, cancellationToken).ConfigureAwait(false);
            ServiceBrokerMetrics.RecordMessageSent(metricTarget, ServiceBrokerDiagnostics.Components.Client);
            return;
        }

        await transport.PublishAsync(outgoing, cancellationToken).ConfigureAwait(false);
        ServiceBrokerMetrics.RecordMessagePublished(metricTarget, ServiceBrokerDiagnostics.Components.Client);
    }

    private static async Task DispatchImmediateBatchAsync(
        IBrokerGrpcTransport transport,
        ScheduledTransportOperationKind operationKind,
        string endpointName,
        List<OutgoingTransportMessage> immediate,
        List<string>? immediatePublishTypes,
        CancellationToken cancellationToken)
    {
        if (operationKind == ScheduledTransportOperationKind.Send)
        {
            await transport.SendBatchAsync(immediate, cancellationToken).ConfigureAwait(false);
            ServiceBrokerMetrics.RecordMessageSent(endpointName, ServiceBrokerDiagnostics.Components.Client, immediate.Count);
            return;
        }

        await transport.PublishBatchAsync(immediate, cancellationToken).ConfigureAwait(false);
        if (immediatePublishTypes is null)
        {
            return;
        }

        foreach (string msgType in immediatePublishTypes)
        {
            ServiceBrokerMetrics.RecordMessagePublished(msgType, ServiceBrokerDiagnostics.Components.Client);
        }
    }

    private static ScheduledMessageHandle MapScheduledResult(
        ScheduledTransportResult result,
        Guid fallbackTokenId,
        Guid fallbackMessageId) =>
        new(
            result.TokenId != Guid.Empty ? result.TokenId : fallbackTokenId,
            result.MessageId != Guid.Empty ? result.MessageId : fallbackMessageId,
            result.ScheduledEnqueueTimeUtc);
}
