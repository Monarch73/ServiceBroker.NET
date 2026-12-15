namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for non-destructive dead-letter queue inspection (<c>FR-049</c>).
/// </summary>
public interface IDeadLetterQueueStore
{
    /// <summary>
    /// Non-destructively peeks up to <paramref name="maxCount"/> dead-letter messages ordered by <c>queuing_order</c>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="deadLetterQueueName">The DLQ queue name.</param>
    /// <param name="deadLetterMessageTypeUri">The canonical DLQ message type URI to filter by.</param>
    /// <param name="maxCount">Maximum number of rows to read.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The peeked DLQ entries.</returns>
    Task<IReadOnlyList<DeadLetterQueueEntry>> PeekAsync(
        string schemaName,
        string deadLetterQueueName,
        string deadLetterMessageTypeUri,
        int maxCount,
        CancellationToken cancellationToken = default);
}
