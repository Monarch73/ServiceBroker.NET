using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Stores;

/// <summary>
/// EF Core implementation of <see cref="IInboxStore"/> for looking up consumer deduplication records
/// and purging expired rows in bounded batches.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class EfCoreInboxStore<TDbContext> : IInboxStore
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;

    /// <summary>
    /// Initializes a new instance of the <see cref="EfCoreInboxStore{TDbContext}"/> class.
    /// </summary>
    /// <param name="dbContext">The scoped <typeparamref name="TDbContext"/>.</param>
    public EfCoreInboxStore(TDbContext dbContext)
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        _dbContext = dbContext;
    }

    /// <inheritdoc />
    public async Task<InboxStateRecord?> FindAsync(
        Guid messageId,
        string endpointName,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);

        InboxState? entity = await _dbContext.Set<InboxState>()
            .AsNoTracking()
            .FirstOrDefaultAsync(
                s => s.MessageId == messageId && s.EndpointName == endpointName,
                cancellationToken).ConfigureAwait(false);

        return entity is null ? null : OutboxEntityMapper.ToRecord(entity);
    }

    /// <inheritdoc />
    public async Task<int> PurgeExpiredAsync(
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
            List<long> expiredIds = await _dbContext.Set<InboxState>()
                .AsNoTracking()
                .Where(s => s.ProcessedAtUtc != null && s.ProcessedAtUtc <= cutoffDateTimeUtc)
                .OrderBy(s => s.ProcessedAtUtc)
                .ThenBy(s => s.Id)
                .Select(s => s.Id)
                .Take(batchSize)
                .ToListAsync(ct).ConfigureAwait(false);

            if (expiredIds.Count == 0)
            {
                return 0;
            }

            return await _dbContext.Set<InboxState>()
                .Where(s => expiredIds.Contains(s.Id))
                .ExecuteDeleteAsync(ct).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }
}
