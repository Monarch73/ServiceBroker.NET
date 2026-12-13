namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Represents an active transactional unit of work for executing Service Broker transport operations
/// without exposing provider-specific connection or transaction types (<c>ADR-001</c>).
/// </summary>
public interface IBrokerTransactionContext : IAsyncDisposable
{
    /// <summary>
    /// Asynchronously commits the underlying transaction and any associated autonomous scope.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the commit operation.</param>
    Task CommitAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Asynchronously rolls back the underlying transaction.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the rollback operation.</param>
    Task RollbackAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Asynchronously rolls back the underlying transaction, swallowing <see cref="InvalidOperationException"/>
    /// when the transaction has already been completed, rolled back, or disconnected.
    /// </summary>
    Task SafeRollbackAsync();

    /// <summary>
    /// Creates a named transaction savepoint inside the active transaction (<c>SPEC-07</c> §4).
    /// </summary>
    /// <param name="savepointName">The SQL-safe savepoint identifier.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to roll back to <paramref name="savepointName"/> when the transaction is still active and committable;
    /// returns <see langword="false"/> if the transaction is doomed or inactive so the caller can perform a full rollback.
    /// </summary>
    /// <param name="savepointName">The savepoint identifier previously created via <see cref="SavepointAsync"/>.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if the savepoint rollback succeeded; otherwise <see langword="false"/>.</returns>
    Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default);
}
