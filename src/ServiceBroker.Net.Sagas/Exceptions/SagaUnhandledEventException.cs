namespace ServiceBroker.Net.Sagas.Exceptions;

/// <summary>
/// Exception thrown when an event arrives for a saga instance whose current state does not define
/// a handler or ignore rule for that event and the machine policy is configured to throw.
/// </summary>
public sealed class SagaUnhandledEventException : SagaException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaUnhandledEventException"/> class.
    /// </summary>
    /// <param name="stateMachineName">The name of the state machine.</param>
    /// <param name="stateName">The saga instance's current state name.</param>
    /// <param name="eventName">The unhandled event name.</param>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="innerException">An optional inner exception.</param>
    public SagaUnhandledEventException(
        string stateMachineName,
        string stateName,
        string eventName,
        Guid correlationId,
        Exception? innerException = null)
        : base(
            $"State machine '{stateMachineName}' does not handle event '{eventName}' while saga '{correlationId:D}' is in state '{stateName}'.",
            innerException)
    {
        StateMachineName = stateMachineName;
        StateName = stateName;
        EventName = eventName;
        CorrelationId = correlationId;
    }

    /// <summary>
    /// Gets the name of the state machine.
    /// </summary>
    public string StateMachineName { get; }

    /// <summary>
    /// Gets the saga instance's current state name.
    /// </summary>
    public string StateName { get; }

    /// <summary>
    /// Gets the unhandled event name.
    /// </summary>
    public string EventName { get; }

    /// <summary>
    /// Gets the saga correlation identifier.
    /// </summary>
    public Guid CorrelationId { get; }
}
