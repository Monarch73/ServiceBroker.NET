using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for SQL Server Service Broker dialog pool state (<c>[sb].[DialogPool]</c>)
/// and database broker instance identity (<c>ADR-003</c>, <c>ADR-004</c>, <c>ADR-011</c>).
/// </summary>
public interface IDialogPoolStore
{
    /// <summary>
    /// Deletes any persisted dialog pool row matching <paramref name="conversationHandle"/> inside the caller's active transaction.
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
    /// Reads an active persisted dialog slot using <c>UPDLOCK, ROWLOCK</c> inside the caller's transaction
    /// without taking key-range locks on missing rows.
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="initiatorService">The initiator Service Broker service URI.</param>
    /// <param name="targetService">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based dialog pool slot index.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The persisted active slot if found; otherwise <see langword="null"/>.</returns>
    Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to insert a new dialog slot row inside the caller's transaction without overwriting an existing row.
    /// Returns <see langword="false"/> if a concurrent writer already inserted the same key (SQL errors 2627/2601)
    /// while the transaction remains committable (<c>XACT_STATE() = 1</c>).
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="initiatorService">The initiator Service Broker service URI.</param>
    /// <param name="targetService">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based dialog pool slot index.</param>
    /// <param name="conversationHandle">The newly assigned conversation handle.</param>
    /// <param name="createdAtUtc">The UTC creation timestamp.</param>
    /// <param name="expiresAtUtc">The UTC expiration timestamp.</param>
    /// <param name="messageCount">The initial message count to persist.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if the row was inserted; <see langword="false"/> on a duplicate-key race.</returns>
    Task<bool> TryInsertSlotAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        Guid conversationHandle,
        DateTime createdAtUtc,
        DateTime expiresAtUtc,
        int messageCount,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Upserts a dialog slot assignment inside the caller's transaction.
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="initiatorService">The initiator Service Broker service URI.</param>
    /// <param name="targetService">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based dialog pool slot index.</param>
    /// <param name="conversationHandle">The newly assigned conversation handle.</param>
    /// <param name="createdAtUtc">The UTC creation timestamp.</param>
    /// <param name="expiresAtUtc">The UTC expiration timestamp.</param>
    /// <param name="messageCount">The initial message count to persist.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task UpsertSlotAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        Guid conversationHandle,
        DateTime createdAtUtc,
        DateTime expiresAtUtc,
        int messageCount,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously deletes all persisted dialog pool rows belonging to <paramref name="initiatorService"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="initiatorService">The initiator Service Broker service URI.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task DeleteByInitiatorAsync(
        string schemaName,
        string initiatorService,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously deletes a persisted dialog slot if its stored handle still matches <paramref name="conversationHandle"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="initiatorService">The initiator Service Broker service URI.</param>
    /// <param name="targetService">The target Service Broker service URI.</param>
    /// <param name="slotIndex">The zero-based dialog pool slot index.</param>
    /// <param name="conversationHandle">The conversation handle expected in the row.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task DeleteSlotIfHandleMatchesAsync(
        string schemaName,
        string initiatorService,
        string targetService,
        int slotIndex,
        Guid conversationHandle,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously deletes all persisted dialog pool rows targeting <paramref name="targetService"/> and
    /// returns their conversation handles so the caller can close them cleanly.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="targetService">The target Service Broker service URI.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The distinct conversation handles deleted from <c>[sb].[DialogPool]</c>.</returns>
    Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(
        string schemaName,
        string targetService,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously queries the current database's <c>service_broker_guid</c> from <c>sys.databases</c>.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The current <c>service_broker_guid</c>, or <see cref="Guid.Empty"/> if unavailable.</returns>
    Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously probes <c>sys.conversation_endpoints</c> and returns the subset of
    /// <paramref name="conversationHandles"/> currently in <c>SO</c> or <c>CO</c> state.
    /// Returns an empty set when <c>VIEW DATABASE STATE</c> permission is denied.
    /// </summary>
    /// <param name="conversationHandles">The conversation handles to probe.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The set of healthy conversation handles.</returns>
    Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(
        IReadOnlyList<Guid> conversationHandles,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes persisted dialog pool rows inside <paramref name="transaction"/> whose
    /// <c>sys.conversation_endpoints.far_broker_instance</c> differs from the current database's
    /// <c>service_broker_guid</c>, excluding any targets in <paramref name="excludedRemoteTargetServices"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="excludedRemoteTargetServices">Target service URIs with explicit <c>RemoteBrokerInstanceGuid</c> routing configured.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The distinct conversation handles deleted from <c>[sb].[DialogPool]</c>.</returns>
    Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        IReadOnlySet<string> excludedRemoteTargetServices,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks in a single SQL query on <paramref name="transaction"/> which of the supplied Service Broker service URIs
    /// exist in <c>sys.services</c> or are send-accessible via <c>HAS_PERMS_BY_NAME(..., 'SERVICE', 'SEND')</c>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="serviceUris">The distinct candidate target service URIs to verify.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The subset of <paramref name="serviceUris"/> that currently exist or are send-accessible.</returns>
    Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> serviceUris,
        CancellationToken cancellationToken = default);
}
