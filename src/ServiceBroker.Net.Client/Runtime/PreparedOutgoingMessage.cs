using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Prepared outgoing envelope, serialized payload bytes, resolved message type registration, and send context.
/// </summary>
internal readonly record struct PreparedOutgoingMessage(
    MessageEnvelope Envelope,
    ReadOnlyMemory<byte> EnvelopeBytes,
    RegisteredMessageType MessageType,
    SendContext Context)
{
    public PreparedOutgoingEnvelope ToPreparedOutgoingEnvelope(
        BrokerOutgoingOperationKind operationKind,
        string endpointName,
        Guid? scheduleTokenId = null,
        DateTimeOffset? scheduledEnqueueTimeUtc = null)
    {
        Envelope.Headers.TryGetValue(ServiceBrokerHeaders.TraceParent, out string? traceParent);
        Envelope.Headers.TryGetValue(ServiceBrokerHeaders.TraceState, out string? traceState);

        return new PreparedOutgoingEnvelope(
            Envelope.MessageId,
            operationKind,
            endpointName,
            Context.PartitionKey,
            Envelope.MessageType,
            Envelope.MessageTypes,
            EnvelopeBytes,
            Envelope.SentAt,
            traceParent,
            traceState,
            scheduleTokenId,
            scheduledEnqueueTimeUtc);
    }
}
