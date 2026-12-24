namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Transport representation of a scheduled outgoing command or event submitted to <c>ServiceBroker.Net.Service</c>.
/// </summary>
internal sealed record ScheduledTransportMessage(
    Guid TokenId,
    ScheduledTransportOperationKind OperationKind,
    OutgoingTransportMessage Message,
    DateTimeOffset ScheduledEnqueueTimeUtc);
