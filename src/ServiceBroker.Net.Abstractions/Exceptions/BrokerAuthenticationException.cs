namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when a gRPC client fails authentication (mapped from gRPC <c>StatusCode.Unauthenticated</c>).
/// Exception messages must never contain raw API keys, bearer tokens, passwords, or certificate secrets.
/// </summary>
public sealed class BrokerAuthenticationException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="BrokerAuthenticationException"/> class.
    /// </summary>
    /// <param name="message">A safe diagnostic error message that excludes raw credentials or tokens.</param>
    /// <param name="innerException">An optional inner exception that caused the authentication failure.</param>
    public BrokerAuthenticationException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
