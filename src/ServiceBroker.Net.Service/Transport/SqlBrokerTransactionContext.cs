using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// SQL Server implementation of <see cref="IBrokerTransactionContext"/> wrapping a <see cref="SqlConnection"/>
/// and <see cref="SqlTransaction"/> with configurable ownership.
/// </summary>
internal sealed class SqlBrokerTransactionContext : IBrokerTransactionContext
{
    private readonly SqlConnection _connection;
    private readonly SqlTransaction _transaction;
    private readonly bool _ownsConnection;
    private readonly bool _ownsTransaction;
    private int _disposed;

    internal SqlBrokerTransactionContext(
        SqlConnection connection,
        SqlTransaction transaction,
        bool ownsConnection = false,
        bool ownsTransaction = true)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        _connection = connection;
        _transaction = transaction;
        _ownsConnection = ownsConnection;
        _ownsTransaction = ownsTransaction;
    }

    internal SqlConnection Connection => _connection;

    internal SqlTransaction Transaction => _transaction;

    internal static SqlBrokerTransactionContext Wrap(SqlConnection connection, SqlTransaction transaction) =>
        new(connection, transaction, ownsConnection: false, ownsTransaction: false);

    internal static SqlBrokerTransactionContext Unwrap(IBrokerTransactionContext transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        return transaction as SqlBrokerTransactionContext
            ?? throw new ArgumentException(
                $"Expected a {nameof(SqlBrokerTransactionContext)} instance, but received {transaction.GetType().Name}.",
                nameof(transaction));
    }

    public Task CommitAsync(CancellationToken cancellationToken = default) =>
        _transaction.CommitAsync(cancellationToken);

    public Task RollbackAsync(CancellationToken cancellationToken = default) =>
        _transaction.RollbackAsync(cancellationToken);

    public async Task SafeRollbackAsync()
    {
        try
        {
            await _transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // Already rolled back, committed, or connection closed.
        }
    }

    public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
        SavepointTransactionManager.SaveAsync(_connection, _transaction, savepointName, cancellationToken);

    public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) =>
        SavepointTransactionManager.TryRollbackToSavepointAsync(_connection, _transaction, savepointName, cancellationToken);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_ownsTransaction)
        {
            await _transaction.DisposeAsync().ConfigureAwait(false);
        }

        if (_ownsConnection)
        {
            await _connection.DisposeAsync().ConfigureAwait(false);
        }
    }
}
