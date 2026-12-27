using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages recurring CRON schedule definitions, origin isolation, native SQL conversation timer lifecycles,
/// atomic fire-and-rearm processing, and startup orphan timer reconciliation.
/// </summary>
public interface IRecurringScheduleService
{
    /// <summary>
    /// Idempotently creates or updates a recurring CRON schedule. Preserves existing pause state on update
    /// and throws <see cref="RecurringScheduleOriginConflictException"/> when targeting a manual schedule from gRPC.
    /// </summary>
    Task<RecurringScheduleUpsertOutcome> UpsertAsync(
        UpsertRecurringScheduleCommand command,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Creates a new <c>Manual</c> recurring CRON schedule, throwing <see cref="RecurringScheduleAlreadyExistsException"/>
    /// if a schedule with the same key already exists for either origin.
    /// </summary>
    Task<RecurringScheduleRecord> CreateManualAsync(
        UpsertRecurringScheduleCommand command,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Updates an existing <c>Manual</c> recurring CRON schedule, preserving pause state and any omitted payload or headers.
    /// Returns <see langword="null"/> when the schedule does not exist, or throws
    /// <see cref="RecurringScheduleOriginConflictException"/> when targeting a <c>Grpc</c>-owned schedule.
    /// </summary>
    Task<RecurringScheduleRecord?> UpdateManualAsync(
        UpdateManualRecurringScheduleCommand command,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Pauses an active recurring schedule (either origin) and closes its timer dialog asynchronously.
    /// </summary>
    Task<RecurringScheduleActionOutcome> PauseAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Resumes a paused recurring schedule (either origin) and arms a fresh timer dialog for its next future occurrence.
    /// </summary>
    Task<RecurringScheduleActionOutcome> ResumeAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Immediately dispatches one instance of a recurring schedule (active or paused, either origin)
    /// without altering its pause state or next scheduled fire time.
    /// </summary>
    Task<RecurringScheduleTriggerOutcome> TriggerNowAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a recurring schedule (either origin) and closes its active timer dialog asynchronously.
    /// </summary>
    Task<bool> DeleteAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Processes a <c>DialogTimer</c> wakeup for <paramref name="timerHandle"/> inside the worker's transaction.
    /// Returns <see langword="true"/> when the timer dialog was re-armed and MUST remain open;
    /// returns <see langword="false"/> when the caller should end <paramref name="timerHandle"/> cleanly.
    /// </summary>
    Task<bool> ProcessDialogTimerAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid timerHandle,
        List<Action> postCommitActions,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Arms fresh timer dialogs for any active (unpaused) recurring schedules whose <c>ConversationHandle</c> is <see langword="null"/>.
    /// </summary>
    Task<int> ReconcileOrphanedTimersAsync(CancellationToken cancellationToken = default);
}
