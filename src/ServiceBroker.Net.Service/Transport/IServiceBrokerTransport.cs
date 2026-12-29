namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Low-level T-SQL transport abstraction executing native SQL Server Service Broker primitives
/// (<c>BEGIN DIALOG</c>, <c>SEND</c>, multicast <c>SEND</c>, <c>WAITFOR (RECEIVE)</c>, <c>END CONVERSATION</c>,
/// and <c>BEGIN CONVERSATION TIMER</c>) inside <c>ServiceBroker.Net.Service</c> (<c>SPEC-03</c>, <c>ADR-001</c>).
/// </summary>
public interface IServiceBrokerTransport
{
    /// <summary>
    /// Opens a new SQL Server Service Broker dialog conversation within <paramref name="transaction"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="fromServiceUri">The initiating Service Broker service URI.</param>
    /// <param name="toServiceUri">The target Service Broker service URI.</param>
    /// <param name="contractUri">The Service Broker contract URI.</param>
    /// <param name="enableEncryption">Whether dialog encryption is enabled.</param>
    /// <param name="lifetimeSeconds">Optional dialog lifetime in seconds.</param>
    /// <param name="brokerInstanceSpecifier">Optional target broker instance specifier (e.g., <c>'CURRENT DATABASE'</c> or remote broker GUID).</param>
    /// <param name="relatedConversationGroupId">Optional related conversation group identifier.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The created Service Broker conversation handle.</returns>
    Task<Guid> BeginDialogAsync(
        IBrokerTransactionContext transaction,
        string fromServiceUri,
        string toServiceUri,
        string contractUri,
        bool enableEncryption = false,
        int? lifetimeSeconds = null,
        string? brokerInstanceSpecifier = null,
        Guid? relatedConversationGroupId = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends a single message payload over an existing Service Broker dialog handle within <paramref name="transaction"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="conversationHandle">The target conversation handle.</param>
    /// <param name="messageTypeUri">The Service Broker message type URI.</param>
    /// <param name="messageBody">The UTF-8 serialized message payload.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task SendAsync(
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends a single payload atomically across multiple 1-to-1 dialog handles using native SQL Server multicast <c>SEND</c> (<c>ADR-007</c>).
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="conversationHandles">The conversation handles to target atomically.</param>
    /// <param name="messageTypeUri">The Service Broker message type URI.</param>
    /// <param name="messageBody">The UTF-8 serialized message payload.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task SendMulticastAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<Guid> conversationHandles,
        string messageTypeUri,
        ReadOnlyMemory<byte> messageBody,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Pre-locks distinct active dialog conversations in SQL Server's native ascending <c>UNIQUEIDENTIFIER</c>
    /// (<see cref="System.Data.SqlTypes.SqlGuid"/>) handle order by issuing a no-op <c>MOVE CONVERSATION @h TO @g</c>
    /// to each dialog's own current conversation group. Prevents AB-BA conversation-group deadlocks across
    /// concurrent multi-dialog sends and multicast publishes without mutating dialog state or ordering.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="conversationHandles">The conversation handles to lock.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task LockConversationsAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<Guid> conversationHandles,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes native <c>WAITFOR (RECEIVE TOP (@BatchSize) ... FROM [schema].[queue]), TIMEOUT @WaitTimeoutMs</c>
    /// within an active <see cref="IBrokerTransactionContext"/> (<c>FR-011</c>, <c>FR-032</c>).
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="schemaName">The SQL schema containing the target queue.</param>
    /// <param name="queueName">The target queue name.</param>
    /// <param name="batchSize">The maximum number of messages to receive.</param>
    /// <param name="waitTimeoutMs">The <c>WAITFOR</c> timeout in milliseconds.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The batch of received broker messages.</returns>
    Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string queueName,
        int batchSize,
        int waitTimeoutMs,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Gracefully ends a Service Broker conversation using standard <c>END CONVERSATION</c>
    /// (optionally <c>WITH ERROR</c>). Strictly NEVER uses <c>WITH CLEANUP</c> (<c>ADR-003</c>).
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="conversationHandle">The conversation handle to end.</param>
    /// <param name="errorCode">Optional Service Broker error code when ending <c>WITH ERROR</c>.</param>
    /// <param name="errorDescription">Optional error description when ending <c>WITH ERROR</c>.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task EndConversationAsync(
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        int? errorCode = null,
        string? errorDescription = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Schedules a durable native SQL Server <c>BEGIN CONVERSATION TIMER</c> on an existing dialog handle (<c>FR-037</c>).
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="conversationHandle">The conversation handle to schedule the timer on.</param>
    /// <param name="timeoutSeconds">The timer delay in seconds.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task BeginConversationTimerAsync(
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        int timeoutSeconds,
        CancellationToken cancellationToken = default);
}
