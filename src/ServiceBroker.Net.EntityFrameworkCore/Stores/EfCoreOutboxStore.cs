using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Stores;

/// <summary>
/// EF Core implementation of <see cref="IOutboxStore"/> supporting retrying execution strategies,
/// pluggable <see cref="IOutboxLockStrategy"/> providers, lock-guarded updates, secret-redacted errors,
/// and bounded expiration purging.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class EfCoreOutboxStore<TDbContext> : IOutboxStore
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;
    private readonly IOutboxLockStrategy _lockStrategy;

    /// <summary>
    /// Initializes a new instance of the <see cref="EfCoreOutboxStore{TDbContext}"/> class.
    /// </summary>
    /// <param name="dbContext">The scoped <typeparamref name="TDbContext"/>.</param>
    /// <param name="lockStrategy">The lock strategy used to claim pending outbox rows.</param>
    public EfCoreOutboxStore(TDbContext dbContext, IOutboxLockStrategy lockStrategy)
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(lockStrategy);

        _dbContext = dbContext;
        _lockStrategy = lockStrategy;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<OutboxMessageRecord>> ClaimBatchAsync(
        Guid lockId,
        int limit,
        DateTimeOffset nowUtc,
        TimeSpan lockDuration,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(limit);
        ArgumentOutOfRangeException.ThrowIfLessThan(lockDuration, TimeSpan.Zero);

        if (limit == 0)
        {
            return [];
        }

        DateTime nowDateTimeUtc = OutboxEntityMapper.ToUtcDateTime(nowUtc);
        DateTime lockedUntilDateTimeUtc = EfCoreRelationalMetadataHelper.NormalizeUtc(nowDateTimeUtc.Add(lockDuration));

        return await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
        {
            IReadOnlyList<OutboxMessage> claimed = await _lockStrategy.ClaimPendingBatchAsync(
                _dbContext,
                lockId,
                limit,
                nowDateTimeUtc,
                lockedUntilDateTimeUtc,
                ct).ConfigureAwait(false);

            if (claimed.Count == 0)
            {
                return (IReadOnlyList<OutboxMessageRecord>)[];
            }

            var records = new OutboxMessageRecord[claimed.Count];
            for (int i = 0; i < claimed.Count; i++)
            {
                records[i] = OutboxEntityMapper.ToRecord(claimed[i]);
            }

            return records;
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task MarkDeliveredAsync(
        IReadOnlyList<long> sequenceNumbers,
        Guid lockId,
        DateTimeOffset deliveredAtUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sequenceNumbers);

        if (sequenceNumbers.Count == 0)
        {
            return;
        }

        long[] ids = sequenceNumbers as long[] ?? [.. sequenceNumbers];
        DateTime deliveredDateTimeUtc = OutboxEntityMapper.ToUtcDateTime(deliveredAtUtc);

        await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
        {
            _ = await _dbContext.Set<OutboxMessage>()
                .Where(m => ids.Contains(m.SequenceNumber) && m.LockId == lockId && m.DeliveredAtUtc == null)
                .ExecuteUpdateAsync(
                    setters => setters
                        .SetProperty(m => m.DeliveredAtUtc, deliveredDateTimeUtc)
                        .SetProperty(m => m.LockId, (Guid?)null)
                        .SetProperty(m => m.LockedUntilUtc, (DateTime?)null),
                    ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task RecordDeliveryFailureAsync(
        IReadOnlyList<long> sequenceNumbers,
        Guid lockId,
        string? lastError,
        DateTimeOffset nextAttemptAtUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sequenceNumbers);

        if (sequenceNumbers.Count == 0)
        {
            return;
        }

        long[] ids = sequenceNumbers as long[] ?? [.. sequenceNumbers];
        DateTime nextAttemptDateTimeUtc = OutboxEntityMapper.ToUtcDateTime(nextAttemptAtUtc);
        string? sanitizedError = SanitizeError(lastError);

        await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
        {
            _ = await _dbContext.Set<OutboxMessage>()
                .Where(m => ids.Contains(m.SequenceNumber) && m.LockId == lockId && m.DeliveredAtUtc == null)
                .ExecuteUpdateAsync(
                    setters => setters
                        .SetProperty(m => m.AttemptCount, m => m.AttemptCount + 1)
                        .SetProperty(m => m.LockId, (Guid?)null)
                        .SetProperty(m => m.LockedUntilUtc, (DateTime?)null)
                        .SetProperty(m => m.NextAttemptAtUtc, nextAttemptDateTimeUtc)
                        .SetProperty(m => m.LastError, sanitizedError),
                    ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task ReleaseLockAsync(
        IReadOnlyList<long> sequenceNumbers,
        Guid lockId,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sequenceNumbers);

        if (sequenceNumbers.Count == 0)
        {
            return;
        }

        long[] ids = sequenceNumbers as long[] ?? [.. sequenceNumbers];

        await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
        {
            _ = await _dbContext.Set<OutboxMessage>()
                .Where(m => ids.Contains(m.SequenceNumber) && m.LockId == lockId && m.DeliveredAtUtc == null)
                .ExecuteUpdateAsync(
                    setters => setters
                        .SetProperty(m => m.LockId, (Guid?)null)
                        .SetProperty(m => m.LockedUntilUtc, (DateTime?)null),
                    ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<int> PurgeDeliveredAsync(
        DateTimeOffset olderThanUtc,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(batchSize);

        if (batchSize == 0)
        {
            return 0;
        }

        DateTime cutoffDateTimeUtc = OutboxEntityMapper.ToUtcDateTime(olderThanUtc);

        return await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
        {
            List<long> expiredIds = await _dbContext.Set<OutboxMessage>()
                .AsNoTracking()
                .Where(m => m.DeliveredAtUtc != null && m.DeliveredAtUtc <= cutoffDateTimeUtc)
                .OrderBy(m => m.DeliveredAtUtc)
                .ThenBy(m => m.SequenceNumber)
                .Select(m => m.SequenceNumber)
                .Take(batchSize)
                .ToListAsync(ct).ConfigureAwait(false);

            if (expiredIds.Count == 0)
            {
                return 0;
            }

            return await _dbContext.Set<OutboxMessage>()
                .Where(m => expiredIds.Contains(m.SequenceNumber))
                .ExecuteDeleteAsync(ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<bool> TryCancelScheduledAsync(
        Guid tokenId,
        DateTimeOffset cancelledAtUtc,
        CancellationToken cancellationToken = default)
    {
        if (tokenId == Guid.Empty)
        {
            return false;
        }

        DateTime nowUtc = OutboxEntityMapper.ToUtcDateTime(cancelledAtUtc);

        return await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
        {
            int affected = await _dbContext.Set<OutboxMessage>()
                .Where(m =>
                    m.ScheduleTokenId == tokenId
                    && m.DeliveredAtUtc == null
                    && (m.LockId == null || m.LockedUntilUtc <= nowUtc))
                .ExecuteUpdateAsync(
                    setters => setters
                        .SetProperty(m => m.DeliveredAtUtc, nowUtc)
                        .SetProperty(m => m.LockId, (Guid?)null)
                        .SetProperty(m => m.LockedUntilUtc, (DateTime?)null),
                    ct).ConfigureAwait(false);

            return affected > 0;
        }, cancellationToken).ConfigureAwait(false);
    }

    private static string? SanitizeError(string? lastError)
    {
        if (lastError is null)
        {
            return null;
        }

        string scrubbed = SensitiveDataRedactor.ScrubSecrets(lastError);
        const int maxLength = OutboxMessageEntityTypeConfiguration.LastErrorMaxLength;
        return scrubbed.Length <= maxLength ? scrubbed : scrubbed[..maxLength];
    }
}
