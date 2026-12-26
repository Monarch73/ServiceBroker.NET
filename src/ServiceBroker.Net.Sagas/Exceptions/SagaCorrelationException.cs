namespace ServiceBroker.Net.Sagas.Exceptions;

/// <summary>
/// Exception thrown when saga event correlation configuration or runtime correlation resolution fails
/// (for example, resolving <see cref="Guid.Empty"/> from a correlation identifier selector).
/// </summary>
public sealed class SagaCorrelationException : SagaException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaCorrelationException"/> class.
    /// </summary>
    /// <param name="message">The diagnostic error message.</param>
    /// <param name="innerException">An optional inner exception.</param>
    public SagaCorrelationException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
