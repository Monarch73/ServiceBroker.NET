namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Observes individual consumer execution attempts for strongly typed messages.
/// </summary>
public interface IConsumeObserver
{
    /// <summary>
    /// Invoked before a consumer executes for <typeparamref name="TMessage"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type.</typeparam>
    /// <param name="context">The consume context passed to the consumer.</param>
    /// <param name="cancellationToken">Cancellation token scoped to the consumer execution.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PreConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;

    /// <summary>
    /// Invoked after a consumer completes processing <typeparamref name="TMessage"/> successfully.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type.</typeparam>
    /// <param name="context">The consume context passed to the consumer.</param>
    /// <param name="cancellationToken">Cancellation token scoped to the consumer execution.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PostConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;

    /// <summary>
    /// Invoked when a consumer throws an exception while processing <typeparamref name="TMessage"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type.</typeparam>
    /// <param name="context">The consume context passed to the consumer.</param>
    /// <param name="exception">The exception thrown by the consumer.</param>
    /// <param name="cancellationToken">Cancellation token scoped to the consumer execution.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task ConsumeFaultAsync<TMessage>(ConsumeContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;
}
