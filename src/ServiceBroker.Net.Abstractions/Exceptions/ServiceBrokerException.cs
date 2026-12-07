namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Base exception for all ServiceBroker.NET framework and transport errors.
/// </summary>
public abstract class ServiceBrokerException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerException"/> class.
    /// </summary>
    /// <param name="message">The diagnostic error message.</param>
    /// <param name="innerException">An optional inner exception that caused this error.</param>
    protected ServiceBrokerException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(message);
    }
}
