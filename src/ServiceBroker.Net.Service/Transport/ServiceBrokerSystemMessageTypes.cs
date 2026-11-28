namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Standard Microsoft SQL Server Service Broker system message type URIs (<c>FR-012</c>, <c>SPEC-04</c>).
/// </summary>
public static class ServiceBrokerSystemMessageTypes
{
    /// <summary>
    /// Sent by SQL Server when the remote endpoint executes <c>END CONVERSATION</c>.
    /// </summary>
    public const string EndDialog = "http://schemas.microsoft.com/SQL/ServiceBroker/EndDialog";

    /// <summary>
    /// Sent by SQL Server when a conversation terminates with an error or lifetime expiration.
    /// </summary>
    public const string Error = "http://schemas.microsoft.com/SQL/ServiceBroker/Error";

    /// <summary>
    /// Sent by SQL Server when a <c>BEGIN CONVERSATION TIMER</c> elapses.
    /// </summary>
    public const string DialogTimer = "http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer";

    /// <summary>
    /// Determines whether <paramref name="messageTypeName"/> is a native SQL Server Service Broker system message type.
    /// </summary>
    /// <param name="messageTypeName">The <c>message_type_name</c> column value returned by <c>RECEIVE</c>.</param>
    /// <returns><see langword="true"/> for <c>EndDialog</c>, <c>Error</c>, or <c>DialogTimer</c>; otherwise <see langword="false"/>.</returns>
    public static bool IsSystemMessageType(string? messageTypeName) =>
        string.Equals(messageTypeName, EndDialog, StringComparison.Ordinal)
        || string.Equals(messageTypeName, Error, StringComparison.Ordinal)
        || string.Equals(messageTypeName, DialogTimer, StringComparison.Ordinal);
}
