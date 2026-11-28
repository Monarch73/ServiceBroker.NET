using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Raw message row dequeued from a native SQL Server Service Broker queue via <c>WAITFOR (RECEIVE)</c>.
/// </summary>
/// <param name="ConversationGroupId">The locked Service Broker conversation group identifier.</param>
/// <param name="ConversationHandle">The Service Broker dialog handle.</param>
/// <param name="MessageSequenceNumber">The sequence number within the dialog.</param>
/// <param name="MessageTypeName">The SQL Service Broker message type name (envelope, dlq, control, or system type).</param>
/// <param name="MessageBody">The raw <c>message_body</c> bytes (empty for empty-body system messages).</param>
/// <param name="ServiceName">The local Service Broker service URI that received this message.</param>
/// <param name="ContractName">The Service Broker contract URI for this dialog.</param>
/// <param name="QueuingOrder">The monotonic queuing order within the queue.</param>
public sealed record ReceivedBrokerMessage(
    Guid ConversationGroupId,
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string MessageTypeName,
    ReadOnlyMemory<byte> MessageBody,
    string ServiceName,
    string ContractName,
    long QueuingOrder);

/// <summary>
/// Low-level T-SQL transport abstraction executing native SQL Server Service Broker primitives
/// (<c>BEGIN DIALOG</c>, <c>SEND</c>, multicast <c>SEND</c>, <c>WAITFOR (RECEIVE)</c>, <c>END CONVERSATION</c>,
/// and <c>BEGIN CONVERSATION TIMER</c>) inside <c>ServiceBroker.Net.Service</c> (<c>SPEC-03</c>, <c>ADR-001</c>).
/// </summary>
public interface IServiceBrokerTransport
{
    /// <summary>
    /// Opens a new SQL Server Service Broker dialog conversation.
    /// </summary>
    Task<Guid> BeginDialogAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string fromServiceUri,
        string toServiceUri,
        string contractUri,
        bool enableEncryption = false,
        int? lifetimeSeconds = null,
        string? brokerInstanceSpecifier = null,
        Guid? relatedConversationGroupId = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends a single message payload over an existing Service Broker dialog handle.
    /// </summary>
    Task SendAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        Guid conversationHandle,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends a single payload atomically across multiple 1-to-1 dialog handles using native SQL Server multicast <c>SEND</c> (<c>ADR-007</c>).
    /// </summary>
    Task SendMulticastAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        IReadOnlyList<Guid> conversationHandles,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes native <c>WAITFOR (RECEIVE TOP (@BatchSize) ... FROM [schema].[queue]), TIMEOUT @WaitTimeoutMs</c>
    /// within an active <see cref="SqlTransaction"/> (<c>FR-011</c>, <c>FR-032</c>).
    /// </summary>
    Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string schemaName,
        string queueName,
        int batchSize,
        int waitTimeoutMs,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Gracefully ends a Service Broker conversation using standard <c>END CONVERSATION</c>
    /// (optionally <c>WITH ERROR</c>). Strictly NEVER uses <c>WITH CLEANUP</c> (<c>ADR-003</c>).
    /// </summary>
    Task EndConversationAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        Guid conversationHandle,
        int? errorCode = null,
        string? errorDescription = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Schedules a durable native SQL Server <c>BEGIN CONVERSATION TIMER</c> on an existing dialog handle (<c>FR-037</c>).
    /// </summary>
    Task BeginConversationTimerAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        Guid conversationHandle,
        int timeoutSeconds,
        CancellationToken cancellationToken = default);
}
