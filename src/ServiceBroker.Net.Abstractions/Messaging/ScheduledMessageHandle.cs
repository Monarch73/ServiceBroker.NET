namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Handle returned when scheduling a message for future delivery, carrying the cancellation <see cref="TokenId"/>.
/// </summary>
/// <param name="TokenId">Unique cancellation token identifier (UUIDv7) for <see cref="IMessageScheduler.CancelScheduledAsync"/>.</param>
/// <param name="MessageId">Unique envelope message identifier (UUIDv7) of the scheduled message.</param>
/// <param name="ScheduledEnqueueTimeUtc">Normalized UTC timestamp when the message is scheduled to be enqueued.</param>
public sealed record ScheduledMessageHandle(
    Guid TokenId,
    Guid MessageId,
    DateTimeOffset ScheduledEnqueueTimeUtc);
