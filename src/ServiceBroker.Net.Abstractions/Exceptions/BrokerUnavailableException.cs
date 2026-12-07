namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when <c>ServiceBroker.Net.Client</c> cannot reach <c>ServiceBroker.Net.Service</c> over gRPC.
/// </summary>
public sealed class BrokerUnavailableException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="BrokerUnavailableException"/> class.
    /// </summary>
    /// <param name="message">The connectivity failure description.</param>
    /// <param name="innerException">An optional inner exception.</param>
    public BrokerUnavailableException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
