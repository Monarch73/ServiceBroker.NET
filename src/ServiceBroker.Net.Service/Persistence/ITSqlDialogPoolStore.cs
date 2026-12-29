using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for the T-SQL native enqueue bridge dialog pool (<c>[sb].[TSqlDialogPool]</c>).
/// </summary>
public interface ITSqlDialogPoolStore
{
    /// <summary>
    /// Deletes any persisted T-SQL dialog pool row matching <paramref name="conversationHandle"/> inside the caller's active transaction.
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="conversationHandle">The conversation handle to remove.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task DeleteByConversationHandleAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously lists up to <paramref name="maxBatchSize"/> expired T-SQL dialog pool slots eligible for asynchronous rotation.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="utcNow">The UTC timestamp threshold compared against <c>[ExpiresAtUtc]</c>.</param>
    /// <param name="maxBatchSize">The maximum number of expired slots to return.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The expired dialog pool slots ordered by expiration timestamp.</returns>
    Task<IReadOnlyList<TSqlExpiredDialogSlot>> ListExpiredSlotsAsync(
        string schemaName,
        DateTime utcNow,
        int maxBatchSize,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically replaces a slot's conversation handle inside <paramref name="transaction"/> when the stored handle still matches
    /// <paramref name="expectedOldHandle"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="targetService">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based dialog pool slot index.</param>
    /// <param name="expectedOldHandle">The conversation handle expected to currently occupy the slot.</param>
    /// <param name="newHandle">The freshly opened conversation handle replacing the expired one.</param>
    /// <param name="createdAtUtc">The UTC creation timestamp of the new dialog.</param>
    /// <param name="expiresAtUtc">The UTC expiration timestamp of the new dialog.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>
    /// The replaced old conversation handle when the row matched <paramref name="expectedOldHandle"/>;
    /// otherwise <see langword="null"/> if another worker already replaced or deleted the slot.
    /// </returns>
    Task<Guid?> ReplaceExpiredSlotAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string targetService,
        int slotIndex,
        Guid expectedOldHandle,
        Guid newHandle,
        DateTime createdAtUtc,
        DateTime expiresAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously deletes all persisted T-SQL dialog pool rows targeting <paramref name="targetService"/> and
    /// returns their distinct conversation handles so the caller can close them cleanly.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="targetService">The target Service Broker service URI.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The distinct conversation handles deleted from <c>[sb].[TSqlDialogPool]</c>.</returns>
    Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(
        string schemaName,
        string targetService,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously deletes all persisted T-SQL dialog pool rows in <paramref name="schemaName"/>
    /// (for example after detecting a database <c>service_broker_guid</c> change via <c>NEW_BROKER</c>).
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task DeleteAllAsync(
        string schemaName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes persisted T-SQL dialog pool rows inside <paramref name="transaction"/> whose
    /// <c>sys.conversation_endpoints.far_broker_instance</c> differs from the current database's
    /// <c>service_broker_guid</c>, excluding any targets in <paramref name="excludedRemoteTargetServices"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="excludedRemoteTargetServices">Target service URIs with explicit <c>RemoteBrokerInstanceGuid</c> routing configured.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The distinct conversation handles deleted from <c>[sb].[TSqlDialogPool]</c>.</returns>
    Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        IReadOnlySet<string> excludedRemoteTargetServices,
        CancellationToken cancellationToken = default);
}
