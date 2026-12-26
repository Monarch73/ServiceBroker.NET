namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Base class representing a named event declared on a <see cref="ServiceBrokerStateMachine{TState}"/>.
/// </summary>
public class SagaEvent
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaEvent"/> class.
    /// </summary>
    /// <param name="name">The non-empty logical event name.</param>
    public SagaEvent(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
    }

    /// <summary>
    /// Gets the logical name of this event.
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// Gets a value indicating whether this event is triggered by a composite fork-join rule.
    /// </summary>
    internal bool IsComposite { get; set; }

    /// <inheritdoc />
    public override string ToString() => Name;
}
