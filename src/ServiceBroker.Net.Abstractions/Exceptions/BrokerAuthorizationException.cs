namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when an authenticated gRPC client is denied access to an operation or resource
/// (mapped from gRPC <c>StatusCode.PermissionDenied</c>).
/// Exception messages must never leak internal ACL policies or matching rules.
/// </summary>
public sealed class BrokerAuthorizationException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="BrokerAuthorizationException"/> class.
    /// </summary>
    /// <param name="message">A safe diagnostic error message that excludes internal ACL policy details.</param>
    /// <param name="innerException">An optional inner exception that caused the authorization failure.</param>
    public BrokerAuthorizationException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
