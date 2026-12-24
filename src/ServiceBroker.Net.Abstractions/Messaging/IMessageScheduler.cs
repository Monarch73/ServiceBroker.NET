using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Schedules durable point-to-point commands and multicast events for future delivery via native SQL Server
/// Service Broker <c>BEGIN CONVERSATION TIMER</c> and cancels pending scheduled messages.
/// </summary>
public interface IMessageScheduler
{
    /// <summary>
    /// Schedules a strongly typed command for point-to-point delivery to <paramref name="endpointName"/>
    /// at the specified <paramref name="scheduledEnqueueTime"/>.
    /// </summary>
    /// <typeparam name="TMessage">The command message contract type.</typeparam>
    /// <param name="endpointName">The target receive endpoint name.</param>
    /// <param name="scheduledEnqueueTime">The target enqueue timestamp (normalized to UTC).</param>
    /// <param name="message">The command message payload.</param>
    /// <param name="configure">Optional callback to customize outgoing message metadata and headers.</param>
    /// <param name="cancellationToken">Token used to cancel the scheduling operation.</param>
    /// <returns>A <see cref="ScheduledMessageHandle"/> carrying the cancellation token and message identifier.</returns>
    Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Schedules a strongly typed command for point-to-point delivery to <paramref name="endpointName"/>
    /// after the specified <paramref name="delay"/>.
    /// </summary>
    /// <typeparam name="TMessage">The command message contract type.</typeparam>
    /// <param name="endpointName">The target receive endpoint name.</param>
    /// <param name="delay">The relative delay before the command is enqueued.</param>
    /// <param name="message">The command message payload.</param>
    /// <param name="configure">Optional callback to customize outgoing message metadata and headers.</param>
    /// <param name="cancellationToken">Token used to cancel the scheduling operation.</param>
    /// <returns>A <see cref="ScheduledMessageHandle"/> carrying the cancellation token and message identifier.</returns>
    Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        TimeSpan delay,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Schedules a strongly typed event for multicast publication at the specified <paramref name="scheduledEnqueueTime"/>.
    /// </summary>
    /// <typeparam name="TMessage">The event message contract type.</typeparam>
    /// <param name="scheduledEnqueueTime">The target enqueue timestamp (normalized to UTC).</param>
    /// <param name="message">The event message payload.</param>
    /// <param name="configure">Optional callback to customize outgoing publish metadata and headers.</param>
    /// <param name="cancellationToken">Token used to cancel the scheduling operation.</param>
    /// <returns>A <see cref="ScheduledMessageHandle"/> carrying the cancellation token and message identifier.</returns>
    Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Schedules a strongly typed event for multicast publication after the specified <paramref name="delay"/>.
    /// </summary>
    /// <typeparam name="TMessage">The event message contract type.</typeparam>
    /// <param name="delay">The relative delay before the event is enqueued.</param>
    /// <param name="message">The event message payload.</param>
    /// <param name="configure">Optional callback to customize outgoing publish metadata and headers.</param>
    /// <param name="cancellationToken">Token used to cancel the scheduling operation.</param>
    /// <returns>A <see cref="ScheduledMessageHandle"/> carrying the cancellation token and message identifier.</returns>
    Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        TimeSpan delay,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Attempts to cancel a pending scheduled message identified by <paramref name="tokenId"/>.
    /// </summary>
    /// <param name="tokenId">The unique cancellation token identifier returned when the message was scheduled.</param>
    /// <param name="cancellationToken">Token used to cancel the cancellation request.</param>
    /// <returns><see langword="true"/> if the pending scheduled message was cancelled before dispatch; otherwise, <see langword="false"/>.</returns>
    Task<bool> CancelScheduledAsync(
        Guid tokenId,
        CancellationToken cancellationToken = default);
}
