using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Observes outgoing point-to-point send, request, and response operations.
/// </summary>
public interface ISendObserver
{
    /// <summary>
    /// Invoked before an outgoing message of type <typeparamref name="TMessage"/> is transmitted.
    /// </summary>
    /// <typeparam name="TMessage">The outgoing message contract type.</typeparam>
    /// <param name="context">The outgoing send context.</param>
    /// <param name="cancellationToken">Cancellation token for the send operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PreSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;

    /// <summary>
    /// Invoked after an outgoing message of type <typeparamref name="TMessage"/> has been sent successfully.
    /// </summary>
    /// <typeparam name="TMessage">The outgoing message contract type.</typeparam>
    /// <param name="context">The outgoing send context.</param>
    /// <param name="cancellationToken">Cancellation token for the send operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PostSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;

    /// <summary>
    /// Invoked when sending an outgoing message of type <typeparamref name="TMessage"/> fails with an exception.
    /// </summary>
    /// <typeparam name="TMessage">The outgoing message contract type.</typeparam>
    /// <param name="context">The outgoing send context.</param>
    /// <param name="exception">The exception thrown during send.</param>
    /// <param name="cancellationToken">Cancellation token for the send operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task SendFaultAsync<TMessage>(SendContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
        where TMessage : class => Task.CompletedTask;
}
