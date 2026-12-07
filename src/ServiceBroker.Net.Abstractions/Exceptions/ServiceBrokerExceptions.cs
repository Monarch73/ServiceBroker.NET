namespace ServiceBroker.Net;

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

/// <summary>
/// Exception thrown when a streamed message delivery exceeds its broker-held lease duration and is rolled back.
/// </summary>
public sealed class DeliveryLeaseExpiredException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="DeliveryLeaseExpiredException"/> class.
    /// </summary>
    /// <param name="deliveryId">The expired broker delivery identifier.</param>
    /// <param name="leaseDuration">The elapsed lease duration.</param>
    public DeliveryLeaseExpiredException(string deliveryId, TimeSpan leaseDuration)
        : base($"Delivery '{deliveryId}' exceeded its broker lease duration ({leaseDuration.TotalSeconds:F1}s) and was rolled back.")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        DeliveryId = deliveryId;
        LeaseDuration = leaseDuration;
    }

    /// <summary>
    /// Gets the broker delivery identifier whose lease expired.
    /// </summary>
    public string DeliveryId { get; }

    /// <summary>
    /// Gets the lease duration that was exceeded.
    /// </summary>
    public TimeSpan LeaseDuration { get; }
}

/// <summary>
/// Exception thrown at startup when two distinct CLR types map to the same logical URN message type identifier.
/// </summary>
public sealed class DuplicateMessageTypeException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="DuplicateMessageTypeException"/> class.
    /// </summary>
    /// <param name="messageTypeUrn">The conflicting logical message type URN.</param>
    /// <param name="firstType">The first registered CLR type.</param>
    /// <param name="secondType">The conflicting second CLR type.</param>
    public DuplicateMessageTypeException(string messageTypeUrn, Type firstType, Type secondType)
        : base($"Logical message type '{messageTypeUrn}' is mapped to both '{firstType?.FullName}' and '{secondType?.FullName}'.")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUrn);
        ArgumentNullException.ThrowIfNull(firstType);
        ArgumentNullException.ThrowIfNull(secondType);

        MessageTypeUrn = messageTypeUrn;
        FirstType = firstType;
        SecondType = secondType;
    }

    /// <summary>
    /// Gets the conflicting logical message type URN.
    /// </summary>
    public string MessageTypeUrn { get; }

    /// <summary>
    /// Gets the first CLR type bound to <see cref="MessageTypeUrn"/>.
    /// </summary>
    public Type FirstType { get; }

    /// <summary>
    /// Gets the second CLR type that conflicted with <see cref="FirstType"/>.
    /// </summary>
    public Type SecondType { get; }
}

/// <summary>
/// Exception thrown when the target SQL Server database has Service Broker disabled (<c>is_broker_enabled = 0</c>).
/// </summary>
public sealed class ServiceBrokerNotEnabledException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerNotEnabledException"/> class.
    /// </summary>
    /// <param name="databaseName">The SQL Server database name where Service Broker is disabled.</param>
    public ServiceBrokerNotEnabledException(string databaseName)
        : base($"SQL Server Service Broker is disabled on database '{databaseName}'. Run: ALTER DATABASE [{databaseName?.Replace("]", "]]", StringComparison.Ordinal)}] SET ENABLE_BROKER;")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);
        DatabaseName = databaseName;
    }

    /// <summary>
    /// Gets the database name where Service Broker is disabled.
    /// </summary>
    public string DatabaseName { get; }
}

/// <summary>
/// Exception thrown when <c>ServiceBroker.Net.Service</c> connects to an unsupported SQL engine edition
/// (such as Azure SQL Database Single DB / Elastic Pool, <c>EngineEdition = 5</c>).
/// </summary>
public sealed class ServiceBrokerUnsupportedEngineException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerUnsupportedEngineException"/> class.
    /// </summary>
    /// <param name="engineEdition">The reported SQL Server <c>SERVERPROPERTY('EngineEdition')</c> value.</param>
    /// <param name="message">The diagnostic message explaining the platform boundary.</param>
    public ServiceBrokerUnsupportedEngineException(int engineEdition, string message)
        : base(message)
    {
        EngineEdition = engineEdition;
    }

    /// <summary>
    /// Gets the unsupported SQL Server engine edition code.
    /// </summary>
    public int EngineEdition { get; }
}

/// <summary>
/// Exception thrown in <c>ValidateOnly</c> mode when required SQL Server Service Broker topology objects are missing.
/// </summary>
public sealed class TopologyValidationException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="TopologyValidationException"/> class.
    /// </summary>
    /// <param name="message">The summary validation error message.</param>
    /// <param name="missingObjects">The list of missing SQL Server Service Broker objects.</param>
    public TopologyValidationException(string message, IReadOnlyList<string> missingObjects)
        : base(message)
    {
        ArgumentNullException.ThrowIfNull(missingObjects);
        MissingObjects = missingObjects;
    }

    /// <summary>
    /// Gets the missing SQL Server Service Broker objects identified during validation.
    /// </summary>
    public IReadOnlyList<string> MissingObjects { get; }
}

/// <summary>
/// Exception thrown when the database metadata schema version is newer than the running service supports.
/// </summary>
public sealed class IncompatibleSchemaVersionException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="IncompatibleSchemaVersionException"/> class.
    /// </summary>
    /// <param name="databaseVersion">The schema version recorded in the database.</param>
    /// <param name="maxSupportedVersion">The highest schema version supported by the running service.</param>
    public IncompatibleSchemaVersionException(int databaseVersion, int maxSupportedVersion)
        : base($"Database schema version {databaseVersion} is newer than maximum supported service schema version {maxSupportedVersion}.")
    {
        DatabaseVersion = databaseVersion;
        MaxSupportedVersion = maxSupportedVersion;
    }

    /// <summary>
    /// Gets the metadata schema version found in the database.
    /// </summary>
    public int DatabaseVersion { get; }

    /// <summary>
    /// Gets the maximum metadata schema version supported by the service.
    /// </summary>
    public int MaxSupportedVersion { get; }
}

/// <summary>
/// Exception thrown when a serialized message exceeds the configured <c>MaxMessageSizeBytes</c> limit.
/// </summary>
public sealed class MessageTooLargeException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessageTooLargeException"/> class.
    /// </summary>
    /// <param name="actualSizeBytes">The actual serialized message size in bytes.</param>
    /// <param name="maxAllowedBytes">The configured maximum allowed size in bytes.</param>
    public MessageTooLargeException(int actualSizeBytes, int maxAllowedBytes)
        : base($"Serialized message size ({actualSizeBytes} bytes) exceeds MaxMessageSizeBytes ({maxAllowedBytes} bytes).")
    {
        ActualSizeBytes = actualSizeBytes;
        MaxAllowedBytes = maxAllowedBytes;
    }

    /// <summary>
    /// Gets the actual serialized message size in bytes.
    /// </summary>
    public int ActualSizeBytes { get; }

    /// <summary>
    /// Gets the maximum allowed message size in bytes.
    /// </summary>
    public int MaxAllowedBytes { get; }
}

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

/// <summary>
/// Exception thrown on the requester when a Request/Response consumer terminates with a fault reply.
/// </summary>
public sealed class RequestFaultException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RequestFaultException"/> class.
    /// </summary>
    /// <param name="requestMessageId">The unique identifier of the faulted request.</param>
    /// <param name="remoteExceptionType">The remote exception type name.</param>
    /// <param name="remoteMessage">The sanitized remote error message.</param>
    /// <param name="errorCode">An optional domain error code.</param>
    public RequestFaultException(
        Guid requestMessageId,
        string? remoteExceptionType,
        string? remoteMessage,
        string? errorCode = null)
        : base($"Remote consumer faulted request '{requestMessageId}' ({NormalizeRemoteExceptionType(remoteExceptionType)}): {NormalizeRemoteMessage(remoteMessage)}")
    {
        RequestMessageId = requestMessageId;
        RemoteExceptionType = NormalizeRemoteExceptionType(remoteExceptionType);
        RemoteMessage = NormalizeRemoteMessage(remoteMessage);
        ErrorCode = string.IsNullOrWhiteSpace(errorCode) ? null : errorCode;
    }

    private static string NormalizeRemoteExceptionType(string? remoteExceptionType) =>
        string.IsNullOrWhiteSpace(remoteExceptionType) ? "UnknownException" : remoteExceptionType;

    private static string NormalizeRemoteMessage(string? remoteMessage) =>
        string.IsNullOrWhiteSpace(remoteMessage) ? "Remote consumer faulted without an error message." : remoteMessage;

    /// <summary>
    /// Gets the unique identifier of the faulted request message.
    /// </summary>
    public Guid RequestMessageId { get; }

    /// <summary>
    /// Gets the remote exception type name reported by the responder.
    /// </summary>
    public string RemoteExceptionType { get; }

    /// <summary>
    /// Gets the sanitized remote error message.
    /// </summary>
    public string RemoteMessage { get; }

    /// <summary>
    /// Gets an optional domain error code associated with the fault.
    /// </summary>
    public string? ErrorCode { get; }
}
