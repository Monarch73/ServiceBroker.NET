namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Specifies how a <see cref="ServiceBrokerStateMachine{TState}"/> handles events arriving for an
/// existing saga whose current state defines no handler or explicit ignore rule for that event.
/// </summary>
public enum UnhandledEventBehavior
{
    /// <summary>
    /// Throws <c>SagaUnhandledEventException</c> so retries or dead-letter handling surface the mismatch.
    /// </summary>
    Throw = 0,

    /// <summary>
    /// Discards and acknowledges the unhandled event without mutating saga state.
    /// </summary>
    Ignore = 1,
}
