using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Extensibility;

/// <summary>
/// Executes outgoing send and publish middleware pipelines, message type resolution, envelope creation,
/// serialization, and size enforcement, forwarding each surviving envelope to an <see cref="IBrokerOutgoingSink"/>
/// without transmitting directly to the broker transport.
/// </summary>
public interface IBrokerEnvelopePreparer
{
    /// <summary>
    /// Prepares a single point-to-point send message and captures it into <paramref name="sink"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type.</typeparam>
    /// <param name="endpointName">The target endpoint name.</param>
    /// <param name="message">The message payload.</param>
    /// <param name="configure">Optional callback to customize the outgoing <see cref="SendContext{TMessage}"/>.</param>
    /// <param name="activeScopeProvider">Optional scoped <see cref="IServiceProvider"/> used to resolve filters.</param>
    /// <param name="sink">The sink receiving the prepared envelope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task PrepareSendAsync<TMessage>(
        string endpointName,
        TMessage message,
        Action<SendContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Prepares a batch of point-to-point send messages sequentially and captures each surviving envelope into <paramref name="sink"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type.</typeparam>
    /// <param name="endpointName">The target endpoint name.</param>
    /// <param name="messages">The message payloads.</param>
    /// <param name="configureEach">Optional callback to customize each outgoing <see cref="SendContext{TMessage}"/>.</param>
    /// <param name="activeScopeProvider">Optional scoped <see cref="IServiceProvider"/> used to resolve filters.</param>
    /// <param name="sink">The sink receiving prepared envelopes.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task PrepareSendBatchAsync<TMessage>(
        string endpointName,
        IEnumerable<TMessage> messages,
        Action<SendContext<TMessage>>? configureEach,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Prepares a single publish event and captures it into <paramref name="sink"/>.
    /// </summary>
    /// <typeparam name="TMessage">The event contract type.</typeparam>
    /// <param name="message">The event payload.</param>
    /// <param name="configure">Optional callback to customize the outgoing <see cref="PublishContext{TMessage}"/>.</param>
    /// <param name="activeScopeProvider">Optional scoped <see cref="IServiceProvider"/> used to resolve filters.</param>
    /// <param name="sink">The sink receiving the prepared envelope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task PreparePublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Prepares a batch of publish events sequentially and captures each surviving envelope into <paramref name="sink"/>.
    /// </summary>
    /// <typeparam name="TMessage">The event contract type.</typeparam>
    /// <param name="messages">The event payloads.</param>
    /// <param name="configureEach">Optional callback to customize each outgoing <see cref="PublishContext{TMessage}"/>.</param>
    /// <param name="activeScopeProvider">Optional scoped <see cref="IServiceProvider"/> used to resolve filters.</param>
    /// <param name="sink">The sink receiving prepared envelopes.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task PreparePublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Prepares a single scheduled point-to-point send message and captures it into <paramref name="sink"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type.</typeparam>
    /// <param name="endpointName">The target endpoint name.</param>
    /// <param name="scheduledEnqueueTime">The target enqueue time (normalized to UTC).</param>
    /// <param name="message">The message payload.</param>
    /// <param name="configure">Optional callback to customize the outgoing <see cref="SendContext{TMessage}"/>.</param>
    /// <param name="activeScopeProvider">Optional scoped <see cref="IServiceProvider"/> used to resolve filters.</param>
    /// <param name="sink">The sink receiving the prepared envelope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A <see cref="ScheduledMessageHandle"/> representing the prepared scheduled (or immediate) message.</returns>
    Task<ScheduledMessageHandle> PrepareScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<SendContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Prepares a single scheduled publish event and captures it into <paramref name="sink"/>.
    /// </summary>
    /// <typeparam name="TMessage">The event contract type.</typeparam>
    /// <param name="scheduledEnqueueTime">The target enqueue time (normalized to UTC).</param>
    /// <param name="message">The event payload.</param>
    /// <param name="configure">Optional callback to customize the outgoing <see cref="PublishContext{TMessage}"/>.</param>
    /// <param name="activeScopeProvider">Optional scoped <see cref="IServiceProvider"/> used to resolve filters.</param>
    /// <param name="sink">The sink receiving the prepared envelope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A <see cref="ScheduledMessageHandle"/> representing the prepared scheduled (or immediate) event.</returns>
    Task<ScheduledMessageHandle> PrepareSchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure,
        IServiceProvider? activeScopeProvider,
        IBrokerOutgoingSink sink,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}
