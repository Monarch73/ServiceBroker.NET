using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Provider-agnostic saga lock strategy using standard tracked EF Core LINQ loading backed by
/// the optimistic <see cref="ISagaState.Version"/> concurrency token. Compatible with SQLite and other providers.
/// </summary>
public sealed class GenericSagaLockStrategy : ISagaLockStrategy
{
    /// <inheritdoc />
    public Task<TState?> LoadForUpdateAsync<TState>(
        DbContext dbContext,
        Guid correlationId,
        CancellationToken cancellationToken = default)
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        return dbContext.Set<TState>()
            .FirstOrDefaultAsync(s => s.CorrelationId == correlationId, cancellationToken);
    }
}
