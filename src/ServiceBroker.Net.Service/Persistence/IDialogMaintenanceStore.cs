using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for explicitly gated administrative cleanup of stale orphaned Service Broker dialogs
/// (<c>ADR-003</c>, <c>ADR-012</c>, <c>FR-049</c>).
/// </summary>
public interface IDialogMaintenanceStore
{
    /// <summary>
    /// Queries stale orphaned conversation handles (<c>ER</c>, <c>DI</c>, <c>DO</c>) older than
    /// <paramref name="olderThanMinutes"/> and terminates them with <c>END CONVERSATION WITH CLEANUP</c>
    /// inside the caller's <paramref name="transaction"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction.</param>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="servicePrefix">The Service Broker service URI prefix.</param>
    /// <param name="olderThanMinutes">Minimum age in minutes before a stale dialog is eligible for cleanup.</param>
    /// <param name="maxDialogs">Maximum number of stale dialogs to clean up in this batch.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The conversation handles successfully cleaned up inside <paramref name="transaction"/>.</returns>
    Task<IReadOnlyList<Guid>> CleanupStaleDialogsAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string servicePrefix,
        int olderThanMinutes,
        int maxDialogs,
        CancellationToken cancellationToken = default);
}
