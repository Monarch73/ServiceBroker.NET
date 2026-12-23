using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Exception thrown when a transient concurrency conflict occurs while claiming or committing
/// an outbox or consumer inbox record (for example, an in-flight duplicate delivery on the same key).
/// </summary>
public sealed class OutboxConcurrencyException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxConcurrencyException"/> class.
    /// </summary>
    /// <param name="message">The diagnostic error message.</param>
    /// <param name="innerException">An optional inner exception that caused the concurrency conflict.</param>
    public OutboxConcurrencyException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
