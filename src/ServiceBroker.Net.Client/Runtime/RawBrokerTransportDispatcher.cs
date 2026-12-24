using System.Diagnostics;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton <see cref="IRawBrokerTransportDispatcher"/> transmitting pre-serialized outgoing envelopes
/// directly to <see cref="IBrokerGrpcTransport"/> without payload deserialization or re-running outgoing filters.
/// </summary>
internal sealed class RawBrokerTransportDispatcher(
    IBrokerGrpcTransport transport,
    ServiceBrokerClientOptions options) : IRawBrokerTransportDispatcher
{
    private readonly IBrokerGrpcTransport _transport = transport ?? throw new ArgumentNullException(nameof(transport));
    private readonly ServiceBrokerClientOptions _options = options ?? throw new ArgumentNullException(nameof(options));

    public int MaxBatchPayloadBytes => _options.MaxBatchPayloadBytes;

    public async Task SendRawBatchAsync(
        IReadOnlyList<PreparedOutgoingEnvelope> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        (OutgoingTransportMessage[] transportMessages, List<ActivityLink>? links, long totalBytes) =
            BuildTransportBatch(messages, BrokerOutgoingOperationKind.Send);

        string destinationName = ResolveSendDestinationName(messages);
        using Activity? activity = StartRawDispatchActivity(
            ServiceBrokerDiagnostics.Operations.Send,
            destinationName,
            messages,
            links,
            totalBytes);

        try
        {
            if (transportMessages.Length == 1)
            {
                await _transport.SendAsync(transportMessages[0], cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await _transport.SendBatchAsync(transportMessages, cancellationToken).ConfigureAwait(false);
            }

            foreach (PreparedOutgoingEnvelope message in messages)
            {
                ServiceBrokerMetrics.RecordMessageSent(message.EndpointName, ServiceBrokerDiagnostics.Components.Client);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            ServiceBrokerDiagnostics.RecordException(activity, ex);
            throw;
        }
    }

    public async Task PublishRawBatchAsync(
        IReadOnlyList<PreparedOutgoingEnvelope> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        (OutgoingTransportMessage[] transportMessages, List<ActivityLink>? links, long totalBytes) =
            BuildTransportBatch(messages, BrokerOutgoingOperationKind.Publish);

        string destinationName = messages[0].PrimaryMessageType;
        using Activity? activity = StartRawDispatchActivity(
            ServiceBrokerDiagnostics.Operations.Publish,
            destinationName,
            messages,
            links,
            totalBytes);

        try
        {
            if (transportMessages.Length == 1)
            {
                await _transport.PublishAsync(transportMessages[0], cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await _transport.PublishBatchAsync(transportMessages, cancellationToken).ConfigureAwait(false);
            }

            foreach (PreparedOutgoingEnvelope message in messages)
            {
                ServiceBrokerMetrics.RecordMessagePublished(message.PrimaryMessageType, ServiceBrokerDiagnostics.Components.Client);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            ServiceBrokerDiagnostics.RecordException(activity, ex);
            throw;
        }
    }

    public async Task ScheduleRawAsync(
        PreparedOutgoingEnvelope message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (message.ScheduleTokenId is not { } tokenId || tokenId == Guid.Empty)
        {
            throw new ArgumentException("Scheduled envelope must specify a non-empty ScheduleTokenId.", nameof(message));
        }

        if (message.ScheduledEnqueueTimeUtc is not { } scheduledEnqueueTimeUtc)
        {
            throw new ArgumentException("Scheduled envelope must specify ScheduledEnqueueTimeUtc.", nameof(message));
        }

        ScheduledTransportOperationKind operationKind = message.OperationKind switch
        {
            BrokerOutgoingOperationKind.Send => ScheduledTransportOperationKind.Send,
            BrokerOutgoingOperationKind.Publish => ScheduledTransportOperationKind.Publish,
            _ => throw new ArgumentOutOfRangeException(
                nameof(message),
                message.OperationKind,
                $"Unsupported outgoing operation kind '{message.OperationKind}'."),
        };

        string endpointName = operationKind == ScheduledTransportOperationKind.Publish
            ? string.Empty
            : message.EndpointName;

        string destinationOrMessageType = operationKind == ScheduledTransportOperationKind.Publish
            ? message.PrimaryMessageType
            : message.EndpointName;

        List<ActivityLink>? links = null;
        if (ServiceBrokerDiagnostics.TryParseTraceContext(message.TraceParent, message.TraceState, out ActivityContext linkedContext))
        {
            links = [new ActivityLink(linkedContext)];
        }

        using Activity? activity = StartRawDispatchActivity(
            ServiceBrokerDiagnostics.Operations.Schedule,
            destinationOrMessageType,
            [message],
            links,
            message.EnvelopeJsonUtf8.Length);
        activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerScheduleTokenId, tokenId.ToString("D"));

        var outgoing = new OutgoingTransportMessage(
            endpointName,
            message.PartitionKey,
            message.MessageTypes,
            message.EnvelopeJsonUtf8);

        var scheduled = new ScheduledTransportMessage(
            tokenId,
            operationKind,
            outgoing,
            scheduledEnqueueTimeUtc.ToUniversalTime());

        try
        {
            _ = await _transport.ScheduleMessageAsync(scheduled, cancellationToken).ConfigureAwait(false);
            ServiceBrokerMetrics.RecordMessageScheduled(destinationOrMessageType, ServiceBrokerDiagnostics.Components.Client);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            ServiceBrokerDiagnostics.RecordException(activity, ex);
            throw;
        }
    }

    private static (OutgoingTransportMessage[] TransportMessages, List<ActivityLink>? Links, long TotalBytes) BuildTransportBatch(
        IReadOnlyList<PreparedOutgoingEnvelope> messages,
        BrokerOutgoingOperationKind operationKind)
    {
        var transportMessages = new OutgoingTransportMessage[messages.Count];
        List<ActivityLink>? links = null;
        long totalBytes = 0;

        for (int i = 0; i < messages.Count; i++)
        {
            PreparedOutgoingEnvelope message = messages[i];
            ArgumentNullException.ThrowIfNull(message);

            string endpointName = operationKind == BrokerOutgoingOperationKind.Publish
                ? string.Empty
                : message.EndpointName;

            transportMessages[i] = new OutgoingTransportMessage(
                endpointName,
                message.PartitionKey,
                message.MessageTypes,
                message.EnvelopeJsonUtf8);

            totalBytes += message.EnvelopeJsonUtf8.Length;

            if (ServiceBrokerDiagnostics.TryParseTraceContext(message.TraceParent, message.TraceState, out ActivityContext linkedContext))
            {
                links ??= [];
                links.Add(new ActivityLink(linkedContext));
            }
        }

        return (transportMessages, links, totalBytes);
    }

    private static Activity? StartRawDispatchActivity(
        string operationType,
        string destinationName,
        IReadOnlyList<PreparedOutgoingEnvelope> messages,
        List<ActivityLink>? links,
        long totalBytes)
    {
        Activity? activity = ServiceBrokerDiagnostics.ActivitySource.StartActivity(
            $"{operationType} {destinationName}",
            ActivityKind.Producer,
            parentContext: default,
            tags: null,
            links: links);

        if (activity is null || !activity.IsAllDataRequested)
        {
            return activity;
        }

        activity.SetTag(ServiceBrokerDiagnostics.Tags.MessagingSystem, ServiceBrokerDiagnostics.MessagingSystem);
        activity.SetTag(ServiceBrokerDiagnostics.Tags.MessagingOperationType, operationType);
        activity.SetTag(ServiceBrokerDiagnostics.Tags.MessagingOperationName, operationType);
        activity.SetTag(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationName);
        activity.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, ServiceBrokerDiagnostics.Components.Client);
        activity.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType, messages[0].PrimaryMessageType);
        activity.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, totalBytes);
        activity.SetTag(ServiceBrokerDiagnostics.Tags.MessagingBatchMessageCount, messages.Count);

        if (messages.Count == 1 && messages[0].MessageId != Guid.Empty)
        {
            activity.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageId, messages[0].MessageId.ToString("D"));
        }

        return activity;
    }

    private static string ResolveSendDestinationName(IReadOnlyList<PreparedOutgoingEnvelope> messages)
    {
        string first = messages[0].EndpointName;
        for (int i = 1; i < messages.Count; i++)
        {
            if (!string.Equals(messages[i].EndpointName, first, StringComparison.OrdinalIgnoreCase))
            {
                return "(multiple)";
            }
        }

        return first;
    }
}
