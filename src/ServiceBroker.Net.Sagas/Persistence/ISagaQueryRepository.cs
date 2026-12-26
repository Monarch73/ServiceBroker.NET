using System.Linq.Expressions;

namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Read-only query interface over persisted saga instances used by diagnostics, tooling, and test harnesses.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public interface ISagaQueryRepository<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Finds a saga instance by its unique <paramref name="correlationId"/>.
    /// </summary>
    /// <param name="correlationId">The saga correlation identifier.</param>
    /// <param name="cancellationToken">Token used to cancel the query.</param>
    /// <returns>The matching saga instance, or <see langword="null"/> if none exists.</returns>
    Task<TState?> FindByIdAsync(Guid correlationId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns all persisted saga instances matching the optional <paramref name="predicate"/>.
    /// </summary>
    /// <param name="predicate">Optional filter predicate; when <see langword="null"/>, returns all instances.</param>
    /// <param name="cancellationToken">Token used to cancel the query.</param>
    /// <returns>A read-only list of matching saga instances.</returns>
    Task<IReadOnlyList<TState>> QueryAsync(
        Expression<Func<TState, bool>>? predicate = null,
        CancellationToken cancellationToken = default);
}
