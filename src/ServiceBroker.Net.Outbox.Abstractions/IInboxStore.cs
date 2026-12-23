namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Storage-agnostic persistence contract for querying and purging consumer inbox deduplication records.
/// </summary>
public interface IInboxStore
{
    /// <summary>
    /// Looks up the deduplication record for the specified (<paramref name="messageId"/>, <paramref name="endpointName"/>) key.
    /// </summary>
    /// <param name="messageId">Incoming message identifier.</param>
    /// <param name="endpointName">Receive endpoint name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The matching <see cref="InboxStateRecord"/>, or <see langword="null"/> if not found.</returns>
    Task<InboxStateRecord?> FindAsync(
        Guid messageId,
        string endpointName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes up to <paramref name="batchSize"/> processed inbox records older than <paramref name="olderThanUtc"/>.
    /// </summary>
    /// <param name="olderThanUtc">Cutoff UTC timestamp; processed rows earlier than this value are eligible for deletion.</param>
    /// <param name="batchSize">Maximum number of rows to delete in this sweep.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of deleted rows.</returns>
    Task<int> PurgeExpiredAsync(
        DateTimeOffset olderThanUtc,
        int batchSize,
        CancellationToken cancellationToken = default);
}
