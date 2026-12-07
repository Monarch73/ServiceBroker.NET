namespace ServiceBroker.Net.Exceptions;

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
