using ServiceBroker.Net.Client.Transport;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Serialized batch item paired with its optional <c>SendContext.ScheduledEnqueueTime</c> for transparent scheduling routing.
/// </summary>
internal sealed record PreparedBatchItem(
    OutgoingTransportMessage TransportMessage,
    string EnvelopeMessageType,
    DateTimeOffset? ScheduledEnqueueTime);
