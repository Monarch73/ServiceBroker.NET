using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Provider-specific strategy for loading a saga state row under a pessimistic update lock
/// inside the active database transaction.
/// </summary>
public interface ISagaLockStrategy
{
    /// <summary>
    /// Loads the tracked <typeparamref name="TState"/> row matching <paramref name="correlationId"/>
    /// while acquiring a provider-appropriate row lock for update.
    /// </summary>
    /// <typeparam name="TState">The saga state type.</typeparam>
    /// <param name="dbContext">The active <see cref="DbContext"/> participating in a database transaction.</param>
    /// <param name="correlationId">The saga primary key identifier.</param>
    /// <param name="cancellationToken">Token used to cancel the query.</param>
    /// <returns>The tracked saga instance if found; otherwise <see langword="null"/>.</returns>
    Task<TState?> LoadForUpdateAsync<TState>(
        DbContext dbContext,
        Guid correlationId,
        CancellationToken cancellationToken = default)
        where TState : class, ISagaState;
}
