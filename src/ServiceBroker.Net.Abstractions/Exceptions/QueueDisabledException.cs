namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when SQL Server has disabled a Service Broker queue (<c>is_receive_enabled = 0</c>).
/// </summary>
public sealed class QueueDisabledException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="QueueDisabledException"/> class.
    /// </summary>
    /// <param name="queueName">The disabled Service Broker queue name.</param>
    /// <param name="innerException">An optional inner exception.</param>
    public QueueDisabledException(string queueName, Exception? innerException = null)
        : base($"Service Broker queue '{queueName}' is disabled (is_receive_enabled = 0).", innerException)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
        QueueName = queueName;
    }

    /// <summary>
    /// Gets the name of the disabled queue.
    /// </summary>
    public string QueueName { get; }
}
