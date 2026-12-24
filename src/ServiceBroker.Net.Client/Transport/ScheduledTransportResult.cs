namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Transport acknowledgement returned when scheduling a message for future delivery.
/// </summary>
internal sealed record ScheduledTransportResult(
    Guid TokenId,
    Guid MessageId,
    DateTimeOffset ScheduledEnqueueTimeUtc);
