namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Factory abstraction for creating persistent broker connection sessions, standard owned transactions,
/// and ambient-transaction-suppressed autonomous transactions (<c>ADR-011</c>, <c>SPEC-07</c>).
/// </summary>
public interface IBrokerTransactionFactory
{
    /// <summary>
    /// Opens a persistent <see cref="IBrokerConnectionSession"/>, optionally configuring <c>SET XACT_ABORT OFF</c>
    /// for savepoint-based receive workers.
    /// </summary>
    /// <param name="ensureXactAbortOff">
    /// <see langword="true"/> to execute <c>SET XACT_ABORT OFF</c> on the opened session before returning it.
    /// </param>
    /// <param name="cancellationToken">A token to cancel opening the session.</param>
    /// <returns>An open <see cref="IBrokerConnectionSession"/> owned by the caller.</returns>
    ValueTask<IBrokerConnectionSession> OpenSessionAsync(
        bool ensureXactAbortOff = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens a connection and begins a <c>ReadCommitted</c> transaction whose lifetime owns both the connection and transaction.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel opening the connection or beginning the transaction.</param>
    /// <returns>An owning <see cref="IBrokerTransactionContext"/>.</returns>
    ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens a connection and begins an autonomous <c>ReadCommitted</c> transaction while suppressing any ambient
    /// <see cref="System.Transactions.TransactionScope"/> with <see cref="System.Transactions.TransactionScopeAsyncFlowOption.Enabled"/>
    /// during connection open and local transaction creation in the same async frame, returning a context that owns both the connection and transaction.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel opening the connection or beginning the transaction.</param>
    /// <returns>An owning autonomous <see cref="IBrokerTransactionContext"/>.</returns>
    ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes <paramref name="action"/> inside an autonomous transaction (suppressing any ambient
    /// <see cref="System.Transactions.TransactionScope"/>), committing on success or safely rolling back on failure.
    /// </summary>
    /// <param name="action">The asynchronous delegate to execute within the autonomous transaction.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task ExecuteAutonomousAsync(
        Func<IBrokerTransactionContext, CancellationToken, Task> action,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes <paramref name="action"/> inside an autonomous transaction (suppressing any ambient
    /// <see cref="System.Transactions.TransactionScope"/>), committing on success and returning its result,
    /// or safely rolling back on failure.
    /// </summary>
    /// <typeparam name="TResult">The result type produced by <paramref name="action"/>.</typeparam>
    /// <param name="action">The asynchronous delegate to execute within the autonomous transaction.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The value returned by <paramref name="action"/>.</returns>
    Task<TResult> ExecuteAutonomousAsync<TResult>(
        Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action,
        CancellationToken cancellationToken = default);
}
