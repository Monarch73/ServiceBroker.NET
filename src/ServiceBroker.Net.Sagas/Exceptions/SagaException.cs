using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Sagas.Exceptions;

/// <summary>
/// Base exception for all errors thrown by the ServiceBroker.NET saga and state machine engine.
/// </summary>
public abstract class SagaException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaException"/> class.
    /// </summary>
    /// <param name="message">The diagnostic error message.</param>
    /// <param name="innerException">An optional inner exception that caused this error.</param>
    protected SagaException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
