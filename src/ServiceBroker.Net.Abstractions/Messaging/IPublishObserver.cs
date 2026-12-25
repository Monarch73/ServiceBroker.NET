using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Observes outgoing event publish operations (including <see cref="Fault{TMessage}"/> events).
/// </summary>
public interface IPublishObserver
{
    /// <summary>
    /// Invoked before an event of type <typeparamref name="TMessage"/> is published.
    /// </summary>
    /// <typeparam name="TMessage">The outgoing event contract type.</typeparam>
    /// <param name="context">The outgoing publish context.</param>
    /// <param name="cancellationToken">Cancellation token for the publish operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;

    /// <summary>
    /// Invoked after an event of type <typeparamref name="TMessage"/> has been published successfully.
    /// </summary>
    /// <typeparam name="TMessage">The outgoing event contract type.</typeparam>
    /// <param name="context">The outgoing publish context.</param>
    /// <param name="cancellationToken">Cancellation token for the publish operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;

    /// <summary>
    /// Invoked when publishing an event of type <typeparamref name="TMessage"/> fails with an exception.
    /// </summary>
    /// <typeparam name="TMessage">The outgoing event contract type.</typeparam>
    /// <param name="context">The outgoing publish context.</param>
    /// <param name="exception">The exception thrown during publish.</param>
    /// <param name="cancellationToken">Cancellation token for the publish operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PublishFaultAsync<TMessage>(PublishContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;
}
