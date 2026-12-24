using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Scoped <see cref="IMessageScheduler"/> delegating to the active <see cref="ConsumeContext"/> when inside a consumer scope,
/// or forwarding <paramref name="scopedProvider"/> to <see cref="IScopedClientDispatcher"/> outside a consumer scope.
/// </summary>
internal sealed class ScopedMessageScheduler(
    IServiceProvider scopedProvider,
    ConsumeContextAccessor accessor,
    IScopedClientDispatcher dispatcher) : IMessageScheduler
{
    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        accessor.Current is { } current
            ? current.ScheduleSendAsync(endpointName, scheduledEnqueueTime, message, configure, cancellationToken)
            : dispatcher.ScheduleSendAsync(
                endpointName,
                scheduledEnqueueTime,
                message,
                configure,
                activeScopeProvider: scopedProvider,
                cancellationToken);

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        TimeSpan delay,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        accessor.Current is { } current
            ? current.ScheduleSendAsync(endpointName, delay, message, configure, cancellationToken)
            : dispatcher.ScheduleSendAsync(
                endpointName,
                delay,
                message,
                configure,
                activeScopeProvider: scopedProvider,
                cancellationToken);

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        accessor.Current is { } current
            ? current.SchedulePublishAsync(scheduledEnqueueTime, message, configure, cancellationToken)
            : dispatcher.SchedulePublishAsync(
                scheduledEnqueueTime,
                message,
                configure,
                activeScopeProvider: scopedProvider,
                cancellationToken);

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        TimeSpan delay,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        accessor.Current is { } current
            ? current.SchedulePublishAsync(delay, message, configure, cancellationToken)
            : dispatcher.SchedulePublishAsync(
                delay,
                message,
                configure,
                activeScopeProvider: scopedProvider,
                cancellationToken);

    public Task<bool> CancelScheduledAsync(
        Guid tokenId,
        CancellationToken cancellationToken = default) =>
        accessor.Current is { } current
            ? current.CancelScheduledAsync(tokenId, cancellationToken)
            : dispatcher.CancelScheduledAsync(tokenId, cancellationToken);
}
