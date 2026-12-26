namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Represents a strongly typed message event declared on a <see cref="ServiceBrokerStateMachine{TState}"/>.
/// </summary>
/// <typeparam name="TMessage">The message contract type triggering this event.</typeparam>
public sealed class SagaEvent<TMessage> : SagaEvent
    where TMessage : class
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaEvent{TMessage}"/> class.
    /// </summary>
    /// <param name="name">The non-empty logical event name.</param>
    public SagaEvent(string name)
        : base(name)
    {
    }

    /// <summary>
    /// Gets the CLR message contract type associated with this event.
    /// </summary>
    public Type MessageType => typeof(TMessage);

    /// <summary>
    /// Gets or sets the owning schedule name when this event represents a scheduled timeout receipt.
    /// </summary>
    internal string? ScheduleName { get; set; }
}
