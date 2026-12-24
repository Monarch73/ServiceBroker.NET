namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Storage-agnostic persistence contract for claiming, acknowledging, failing, releasing,
/// and purging transactional outbox messages.
/// </summary>
public interface IOutboxStore
{
    /// <summary>
    /// Atomically claims up to <paramref name="limit"/> eligible pending outbox messages under <paramref name="lockId"/>
    /// with a lease expiring at <paramref name="nowUtc"/> + <paramref name="lockDuration"/>.
    /// </summary>
    /// <param name="lockId">Unique lease identifier owned by the claiming worker.</param>
    /// <param name="limit">Maximum number of pending rows to claim.</param>
    /// <param name="nowUtc">Current UTC timestamp.</param>
    /// <param name="lockDuration">Lease duration for claimed rows.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The claimed outbox records ordered by ascending sequence number.</returns>
    Task<IReadOnlyList<OutboxMessageRecord>> ClaimBatchAsync(
        Guid lockId,
        int limit,
        DateTimeOffset nowUtc,
        TimeSpan lockDuration,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Marks the specified claimed outbox messages as delivered when still owned by <paramref name="lockId"/>.
    /// </summary>
    /// <param name="sequenceNumbers">Sequence numbers of the delivered messages.</param>
    /// <param name="lockId">Expected lease identifier.</param>
    /// <param name="deliveredAtUtc">UTC timestamp when delivery succeeded.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task MarkDeliveredAsync(
        IReadOnlyList<long> sequenceNumbers,
        Guid lockId,
        DateTimeOffset deliveredAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Records a transient delivery failure, increments <c>AttemptCount</c>, releases the lease,
    /// and schedules the next retry at <paramref name="nextAttemptAtUtc"/> when still owned by <paramref name="lockId"/>.
    /// </summary>
    /// <param name="sequenceNumbers">Sequence numbers of the failed messages.</param>
    /// <param name="lockId">Expected lease identifier.</param>
    /// <param name="lastError">Optional sanitized diagnostic error message.</param>
    /// <param name="nextAttemptAtUtc">UTC timestamp before which retry must wait.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task RecordDeliveryFailureAsync(
        IReadOnlyList<long> sequenceNumbers,
        Guid lockId,
        string? lastError,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Releases the delivery lease on the specified unattempted messages when still owned by <paramref name="lockId"/>.
    /// </summary>
    /// <param name="sequenceNumbers">Sequence numbers whose locks should be released.</param>
    /// <param name="lockId">Expected lease identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task ReleaseLockAsync(
        IReadOnlyList<long> sequenceNumbers,
        Guid lockId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes up to <paramref name="batchSize"/> delivered outbox messages older than <paramref name="olderThanUtc"/>.
    /// </summary>
    /// <param name="olderThanUtc">Cutoff UTC timestamp; delivered rows earlier than this value are eligible for deletion.</param>
    /// <param name="batchSize">Maximum number of rows to delete in this sweep.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of deleted rows.</returns>
    Task<int> PurgeDeliveredAsync(
        DateTimeOffset olderThanUtc,
        int batchSize,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically cancels a committed, pending, unlocked scheduled outbox message matching <paramref name="tokenId"/>
    /// so it will never be dispatched by the outbox delivery service.
    /// </summary>
    /// <param name="tokenId">The UUIDv7 schedule cancellation token identifier.</param>
    /// <param name="cancelledAtUtc">UTC timestamp recorded as the completion/cancellation timestamp.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true"/> if a pending unlocked row was cancelled; otherwise <see langword="false"/>.</returns>
    Task<bool> TryCancelScheduledAsync(
        Guid tokenId,
        DateTimeOffset cancelledAtUtc,
        CancellationToken cancellationToken = default);
}
