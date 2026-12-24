namespace ServiceBroker.Net.Outbox;

/// <summary>
/// Scoped buffer staging outgoing <see cref="OutboxMessageRecord"/> entries into the current unit of work
/// so they commit atomically with domain state changes.
/// </summary>
public interface IOutboxMessageBuffer
{
    /// <summary>
    /// Enqueues an outgoing outbox message into the active unit of work.
    /// </summary>
    /// <param name="message">The prepared outbox message record.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    ValueTask EnqueueAsync(OutboxMessageRecord message, CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to remove an uncommitted scheduled <see cref="OutboxMessageRecord"/> matching
    /// <paramref name="tokenId"/> from the active unit of work before persistence.
    /// </summary>
    /// <param name="tokenId">The UUIDv7 schedule cancellation token identifier.</param>
    /// <returns><see langword="true"/> if a matching uncommitted scheduled entry was removed; otherwise <see langword="false"/>.</returns>
    bool TryRemoveScheduled(Guid tokenId);
}
