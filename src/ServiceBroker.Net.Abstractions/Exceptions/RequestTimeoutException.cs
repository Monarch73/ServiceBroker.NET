namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when a Request/Response invocation exceeds its configured timeout.
/// </summary>
public sealed class RequestTimeoutException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RequestTimeoutException"/> class.
    /// </summary>
    /// <param name="requestMessageId">The unique message identifier of the timed-out request.</param>
    /// <param name="timeout">The configured request timeout.</param>
    public RequestTimeoutException(Guid requestMessageId, TimeSpan timeout)
        : base($"Request '{requestMessageId}' timed out after {timeout.TotalMilliseconds:F0} ms.")
    {
        RequestMessageId = requestMessageId;
        Timeout = timeout;
    }

    /// <summary>
    /// Gets the unique identifier of the timed-out request message.
    /// </summary>
    public Guid RequestMessageId { get; }

    /// <summary>
    /// Gets the timeout duration that elapsed.
    /// </summary>
    public TimeSpan Timeout { get; }
}
