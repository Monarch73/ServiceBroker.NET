using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction over <c>[sb].[RecurringSchedules]</c> supporting serialized multi-replica upserts,
/// PK-first timer locking, pause/resume/delete lifecycle updates, and management inspection.
/// </summary>
public interface IRecurringScheduleStore
{
    /// <summary>
    /// Reads and locks a recurring schedule row by primary key <paramref name="scheduleKey"/>
    /// using <c>UPDLOCK, HOLDLOCK</c> so concurrent multi-replica inserts and updates serialize cleanly.
    /// </summary>
    Task<RecurringScheduleLockedRow?> GetForUpsertLockedAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Inserts a new recurring CRON schedule row inside <paramref name="transaction"/>.
    /// </summary>
    Task InsertAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        RecurringScheduleWriteModel model,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Updates the definition columns of an existing recurring CRON schedule without modifying its persisted origin.
    /// </summary>
    Task UpdateDefinitionAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        RecurringScheduleWriteModel model,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Locks a recurring schedule row associated with <paramref name="conversationHandle"/> using strict PK-first lock ordering
    /// to avoid lock-order inversion deadlocks against control-plane mutations.
    /// </summary>
    Task<RecurringScheduleLockedRow?> TryLockByConversationHandleAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Locks a recurring schedule row by primary key <paramref name="scheduleKey"/> using <c>UPDLOCK, ROWLOCK</c>.
    /// </summary>
    Task<RecurringScheduleLockedRow?> TryLockByKeyAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Records a timer firing, misfire skip, or early-wakeup re-arm update on the schedule row.
    /// </summary>
    Task RecordFireAndRearmAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        Guid? conversationHandle,
        DateTime? nextFireTimeUtc,
        DateTime? lastFireTimeUtc,
        bool incrementFireCount,
        DateTime updatedAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Updates the pause state, active conversation handle, and next fire time of a recurring schedule.
    /// </summary>
    Task SetPausedStateAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        bool isPaused,
        Guid? conversationHandle,
        DateTime? nextFireTimeUtc,
        DateTime updatedAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a recurring schedule row and returns whether it existed along with its previous conversation handle.
    /// </summary>
    Task<(bool Deleted, Guid? OldConversationHandle)> DeleteAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string scheduleKey,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Lists schedule keys of active (unpaused) recurring schedules whose <c>ConversationHandle</c> is <see langword="null"/>.
    /// </summary>
    Task<IReadOnlyList<string>> ListActiveKeysWithNullHandleAsync(
        string schemaName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns up to <paramref name="maxCount"/> recurring schedules ordered by pause state and next fire time ascending.
    /// </summary>
    Task<IReadOnlyList<RecurringScheduleRecord>> ListAsync(
        string schemaName,
        int maxCount,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns aggregate counts of total, active, and paused recurring schedules.
    /// </summary>
    Task<RecurringScheduleCounts> GetCountsAsync(
        string schemaName,
        CancellationToken cancellationToken = default);
}
