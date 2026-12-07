namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when ServiceBroker.NET configuration, endpoint registration, or SQL identifier validation fails.
/// </summary>
public sealed class ServiceBrokerConfigurationException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerConfigurationException"/> class.
    /// </summary>
    /// <param name="message">The configuration error description.</param>
    /// <param name="innerException">An optional inner exception.</param>
    public ServiceBrokerConfigurationException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
