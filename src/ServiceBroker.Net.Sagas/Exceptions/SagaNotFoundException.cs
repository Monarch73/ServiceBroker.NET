namespace ServiceBroker.Net.Sagas.Exceptions;

/// <summary>
/// Exception thrown when an event targets a saga instance that does not exist and the configured
/// missing-instance policy is set to fault.
/// </summary>
public sealed class SagaNotFoundException : SagaException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaNotFoundException"/> class.
    /// </summary>
    /// <param name="stateMachineName">The name of the state machine handling the event.</param>
    /// <param name="eventName">The name of the event that could not be matched.</param>
    /// <param name="correlationId">The correlation identifier if resolved, or <see langword="null"/> for predicate correlation.</param>
    /// <param name="innerException">An optional inner exception.</param>
    public SagaNotFoundException(
        string stateMachineName,
        string eventName,
        Guid? correlationId = null,
        Exception? innerException = null)
        : base(BuildMessage(stateMachineName, eventName, correlationId), innerException)
    {
        StateMachineName = stateMachineName;
        EventName = eventName;
        CorrelationId = correlationId;
    }

    /// <summary>
    /// Gets the name of the state machine that raised the error.
    /// </summary>
    public string StateMachineName { get; }

    /// <summary>
    /// Gets the name of the event that could not be matched to a saga instance.
    /// </summary>
    public string EventName { get; }

    /// <summary>
    /// Gets the correlation identifier when known; otherwise <see langword="null"/>.
    /// </summary>
    public Guid? CorrelationId { get; }

    private static string BuildMessage(string stateMachineName, string eventName, Guid? correlationId) =>
        correlationId is { } id
            ? $"Saga instance '{id:D}' was not found for state machine '{stateMachineName}' while handling event '{eventName}'."
            : $"No matching saga instance was found for state machine '{stateMachineName}' while handling event '{eventName}'.";
}
