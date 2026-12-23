using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Provider-specific strategy for atomically claiming pending <see cref="OutboxMessage"/> rows
/// under a delivery lease without blocking peer worker replicas.
/// </summary>
public interface IOutboxLockStrategy
{
    /// <summary>
    /// Atomically claims up to <paramref name="limit"/> eligible pending outbox messages
    /// under <paramref name="lockId"/> until <paramref name="lockedUntilUtc"/>.
    /// </summary>
    /// <param name="dbContext">The active <see cref="DbContext"/> scoped to the polling cycle.</param>
    /// <param name="lockId">Unique lease identifier owned by the claiming worker.</param>
    /// <param name="limit">Maximum number of pending rows to claim.</param>
    /// <param name="nowUtc">Current UTC timestamp.</param>
    /// <param name="lockedUntilUtc">UTC expiration timestamp for the acquired lease.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The claimed rows sorted by ascending <see cref="OutboxMessage.SequenceNumber"/>.</returns>
    Task<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
        DbContext dbContext,
        Guid lockId,
        int limit,
        DateTime nowUtc,
        DateTime lockedUntilUtc,
        CancellationToken cancellationToken = default);
}
