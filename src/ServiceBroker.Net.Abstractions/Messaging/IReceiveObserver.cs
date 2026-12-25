namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Observes incoming broker message deliveries at the receive pipeline boundary.
/// </summary>
public interface IReceiveObserver
{
    /// <summary>
    /// Invoked before a received message delivery is deserialized and dispatched to consumers.
    /// </summary>
    /// <param name="context">The receive context describing the broker delivery.</param>
    /// <param name="cancellationToken">Cancellation token scoped to the delivery attempt.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PreReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked after a received message delivery completes processing without an unhandled failure.
    /// </summary>
    /// <param name="context">The receive context with elapsed processing duration populated.</param>
    /// <param name="cancellationToken">Cancellation token scoped to the delivery attempt.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PostReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked when processing a received message delivery fails with an exception.
    /// </summary>
    /// <param name="context">The receive context with elapsed processing duration populated.</param>
    /// <param name="exception">The exception that caused the receive failure.</param>
    /// <param name="cancellationToken">Cancellation token scoped to the delivery attempt.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task ReceiveFaultAsync(ReceiveContext context, Exception exception, CancellationToken cancellationToken = default) => Task.CompletedTask;
}
