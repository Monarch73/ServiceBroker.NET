using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for non-destructive dead-letter queue inspection (<c>FR-049</c>).
/// </summary>
public interface IDeadLetterQueueStore
{
    /// <summary>
    /// Non-destructively peeks matching dead-letter messages ordered by <c>queuing_order</c>,
    /// enforcing match-count, scan-count, and cumulative byte bounds during streaming.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="deadLetterQueueName">The DLQ queue name.</param>
    /// <param name="deadLetterMessageTypeUri">The canonical DLQ message type URI to filter by.</param>
    /// <param name="maxMatches">Maximum number of matching rows to return.</param>
    /// <param name="maxScanCount">Maximum number of DLQ entries to inspect.</param>
    /// <param name="maxScanBytes">Maximum cumulative payload bytes to scan (always permitting at least 1 message).</param>
    /// <param name="predicate">Optional predicate applied while streaming; non-matching rows are discarded immediately.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The matched entries together with scan statistics and truncation indicator.</returns>
    Task<DeadLetterPeekBatch> PeekAsync(
        string schemaName,
        string deadLetterQueueName,
        string deadLetterMessageTypeUri,
        int maxMatches,
        int maxScanCount,
        long maxScanBytes,
        Func<DeadLetterQueueEntry, bool>? predicate = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks whether a Service Broker service with the specified URI exists in <c>sys.services</c>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="serviceUri">The full Service Broker service URI to check.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> when the service exists; otherwise <see langword="false"/>.</returns>
    Task<bool> ServiceExistsAsync(
        IBrokerTransactionContext transaction,
        string serviceUri,
        CancellationToken cancellationToken = default);
}
