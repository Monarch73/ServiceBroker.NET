namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Typed outgoing publish context carrying <typeparamref name="TMessage"/>.
/// </summary>
/// <typeparam name="TMessage">The outgoing event contract type.</typeparam>
/// <param name="message">The outgoing event payload.</param>
public sealed class PublishContext<TMessage>(TMessage message) : SendContext
    where TMessage : class
{
    /// <summary>
    /// Gets the strongly typed outgoing event payload.
    /// </summary>
    public TMessage Message { get; } = message ?? throw new ArgumentNullException(nameof(message));
}
