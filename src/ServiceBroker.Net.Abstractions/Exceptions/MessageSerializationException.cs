namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when a message envelope or payload cannot be serialized or deserialized.
/// </summary>
public sealed class MessageSerializationException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessageSerializationException"/> class.
    /// </summary>
    /// <param name="message">The serialization failure description.</param>
    /// <param name="innerException">An optional inner exception.</param>
    public MessageSerializationException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
