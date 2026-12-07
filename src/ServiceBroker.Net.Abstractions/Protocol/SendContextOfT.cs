namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Typed outgoing send context carrying <typeparamref name="TMessage"/>.
/// </summary>
/// <typeparam name="TMessage">The outgoing message contract type.</typeparam>
/// <param name="message">The outgoing message payload.</param>
public sealed class SendContext<TMessage>(TMessage message) : SendContext
    where TMessage : class
{
    /// <summary>
    /// Gets the strongly typed outgoing message payload.
    /// </summary>
    public TMessage Message { get; } = message ?? throw new ArgumentNullException(nameof(message));
}
