namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Outcome of scheduling a message through <see cref="IScheduledMessageService"/>.
/// </summary>
/// <param name="TokenId">Cancellation token identifier (UUIDv7) assigned to the scheduled message.</param>
/// <param name="MessageId">Envelope message identifier.</param>
/// <param name="ScheduledEnqueueTimeUtc">Normalized UTC enqueue timestamp.</param>
/// <param name="DispatchedImmediately"><see langword="true"/> when the scheduled time was already due and the message was dispatched immediately.</param>
public sealed record ScheduledMessageResult(
    Guid TokenId,
    Guid MessageId,
    DateTimeOffset ScheduledEnqueueTimeUtc,
    bool DispatchedImmediately);
