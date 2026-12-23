using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Provider-agnostic outbox lock strategy implemented with pure EF Core LINQ candidate selection,
/// conditional <c>ExecuteUpdateAsync</c>, and lease re-querying. Compatible with SQLite and other relational providers.
/// </summary>
public sealed class GenericOutboxLockStrategy : IOutboxLockStrategy
{
    /// <inheritdoc />
    public async Task<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
        DbContext dbContext,
        Guid lockId,
        int limit,
        DateTime nowUtc,
        DateTime lockedUntilUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        if (limit <= 0)
        {
            return [];
        }

        DateTime normalizedNowUtc = EfCoreRelationalMetadataHelper.NormalizeUtc(nowUtc);
        DateTime normalizedLockedUntilUtc = EfCoreRelationalMetadataHelper.NormalizeUtc(lockedUntilUtc);

        List<long> candidateIds = await dbContext.Set<OutboxMessage>()
            .AsNoTracking()
            .Where(m =>
                m.DeliveredAtUtc == null
                && (m.NextAttemptAtUtc == null || m.NextAttemptAtUtc <= normalizedNowUtc)
                && (m.LockedUntilUtc == null || m.LockedUntilUtc <= normalizedNowUtc))
            .OrderBy(m => m.SequenceNumber)
            .Select(m => m.SequenceNumber)
            .Take(limit)
            .ToListAsync(cancellationToken).ConfigureAwait(false);

        if (candidateIds.Count == 0)
        {
            return [];
        }

        int updated = await dbContext.Set<OutboxMessage>()
            .Where(m =>
                candidateIds.Contains(m.SequenceNumber)
                && m.DeliveredAtUtc == null
                && (m.NextAttemptAtUtc == null || m.NextAttemptAtUtc <= normalizedNowUtc)
                && (m.LockedUntilUtc == null || m.LockedUntilUtc <= normalizedNowUtc))
            .ExecuteUpdateAsync(
                setters => setters
                    .SetProperty(m => m.LockId, lockId)
                    .SetProperty(m => m.LockedUntilUtc, normalizedLockedUntilUtc),
                cancellationToken).ConfigureAwait(false);

        if (updated == 0)
        {
            return [];
        }

        return await dbContext.Set<OutboxMessage>()
            .AsNoTracking()
            .Where(m => m.LockId == lockId && m.DeliveredAtUtc == null)
            .OrderBy(m => m.SequenceNumber)
            .ToListAsync(cancellationToken).ConfigureAwait(false);
    }
}
