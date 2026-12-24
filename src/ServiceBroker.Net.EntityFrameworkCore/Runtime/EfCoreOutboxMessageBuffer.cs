using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

/// <summary>
/// Scoped <see cref="IOutboxMessageBuffer"/> adding staged <see cref="OutboxMessage"/> entities
/// to the active <typeparamref name="TDbContext"/> change tracker without calling <c>SaveChangesAsync</c>,
/// so they commit atomically with domain state changes.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class EfCoreOutboxMessageBuffer<TDbContext> : IOutboxMessageBuffer
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;

    /// <summary>
    /// Initializes a new instance of the <see cref="EfCoreOutboxMessageBuffer{TDbContext}"/> class.
    /// </summary>
    /// <param name="dbContext">The scoped <typeparamref name="TDbContext"/>.</param>
    public EfCoreOutboxMessageBuffer(TDbContext dbContext)
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        _dbContext = dbContext;
    }

    /// <summary>
    /// Gets the unique UUIDv7 Bus Outbox unit-of-work identifier associated with this scope.
    /// </summary>
    public Guid OutboxId { get; } = Guid.CreateVersion7();

    /// <inheritdoc />
    public ValueTask EnqueueAsync(OutboxMessageRecord message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        OutboxMessage entity = OutboxEntityMapper.ToEntity(message);
        _dbContext.Set<OutboxMessage>().Add(entity);
        ServiceBrokerOutboxMetrics.RecordOutboxEnqueued(message.OperationKind);

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public bool TryRemoveScheduled(Guid tokenId)
    {
        if (tokenId == Guid.Empty)
        {
            return false;
        }

        foreach (EntityEntry<OutboxMessage> entry in _dbContext.ChangeTracker.Entries<OutboxMessage>())
        {
            if (entry.State == EntityState.Added && entry.Entity.ScheduleTokenId == tokenId)
            {
                entry.State = EntityState.Detached;
                return true;
            }
        }

        return false;
    }
}
