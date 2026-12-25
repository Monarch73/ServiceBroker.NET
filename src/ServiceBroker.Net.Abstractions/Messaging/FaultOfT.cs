namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Typed fault event published when a consumer processing <typeparamref name="TMessage"/> fails terminally.
/// </summary>
/// <typeparam name="TMessage">The faulted message contract type.</typeparam>
public sealed record Fault<TMessage> : Fault
    where TMessage : class
{
    /// <summary>
    /// The original message payload that caused the terminal failure.
    /// </summary>
    public required TMessage Message { get; init; }
}
