namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Processes incoming strongly typed messages of type <typeparamref name="TMessage"/> (<c>FR-015</c>).
/// A fresh DI <c>AsyncServiceScope</c> is created per consumed message (<c>FR-016</c>).
/// </summary>
/// <typeparam name="TMessage">The incoming message contract type.</typeparam>
public interface IConsumer<in TMessage>
    where TMessage : class
{
    /// <summary>
    /// Consumes a single received message within an isolated DI scope.
    /// </summary>
    Task ConsumeAsync(
        ConsumeContext<TMessage> context,
        CancellationToken cancellationToken = default);
}
