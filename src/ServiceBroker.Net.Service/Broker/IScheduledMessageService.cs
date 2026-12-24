using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Coordinates durable public message scheduling and cancellation backed by native SQL Server
/// <c>BEGIN CONVERSATION TIMER</c> dialogs.
/// </summary>
public interface IScheduledMessageService
{
    /// <summary>
    /// Schedules a message inside a standalone committed SQL transaction.
    /// </summary>
    Task<ScheduledMessageResult> ScheduleAsync(
        ScheduleMessageCommand command,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Schedules a message inside an already-open <see cref="IBrokerTransactionContext"/> (for atomic consume-and-schedule).
    /// </summary>
    Task<ScheduledMessageResult> ScheduleOnTransactionAsync(
        IBrokerTransactionContext transaction,
        ScheduleMessageCommand command,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically cancels a pending scheduled message by <paramref name="tokenId"/>.
    /// Returns <see langword="true"/> if cancelled before dispatch; <see langword="false"/> otherwise.
    /// </summary>
    Task<bool> CancelAsync(
        Guid tokenId,
        CancellationToken cancellationToken = default);
}
