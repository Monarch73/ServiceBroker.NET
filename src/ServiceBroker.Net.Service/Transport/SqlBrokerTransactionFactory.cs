using System.Transactions;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// SQL Server implementation of <see cref="IBrokerTransactionFactory"/> backed by <see cref="ISqlConnectionFactory"/>.
/// </summary>
internal sealed class SqlBrokerTransactionFactory : IBrokerTransactionFactory
{
    private readonly ISqlConnectionFactory _connectionFactory;

    public SqlBrokerTransactionFactory(ISqlConnectionFactory connectionFactory)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        _connectionFactory = connectionFactory;
    }

    public async ValueTask<IBrokerConnectionSession> OpenSessionAsync(
        bool ensureXactAbortOff = false,
        CancellationToken cancellationToken = default)
    {
        SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        if (ensureXactAbortOff)
        {
            try
            {
                await SavepointTransactionManager
                    .EnsureXactAbortOffAsync(connection, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch
            {
                await connection.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }

        return new SqlBrokerConnectionSession(connection);
    }

    public async ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default)
    {
        SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        try
        {
            var transaction = (SqlTransaction)await connection
                .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
                .ConfigureAwait(false);
            return new SqlBrokerTransactionContext(connection, transaction, ownsConnection: true, ownsTransaction: true);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public async ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default)
    {
        // Suppress ambient TransactionScope while opening and starting the local SQL transaction so the
        // SqlConnection never enlists in an outer scope; dispose the suppression scope in this same async frame
        // so TransactionScope.Dispose() never observes a mismatched async-local scope on caller return.
        using var scope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        try
        {
            var transaction = (SqlTransaction)await connection
                .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
                .ConfigureAwait(false);
            scope.Complete();
            return new SqlBrokerTransactionContext(connection, transaction, ownsConnection: true, ownsTransaction: true);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public Task ExecuteAutonomousAsync(
        Func<IBrokerTransactionContext, CancellationToken, Task> action,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(action);
        return ExecuteAutonomousAsync(
            async (context, ct) =>
            {
                await action(context, ct).ConfigureAwait(false);
                return 0;
            },
            cancellationToken);
    }

    public async Task<TResult> ExecuteAutonomousAsync<TResult>(
        Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(action);

        using var scope = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);
        await using var context = new SqlBrokerTransactionContext(
            connection,
            transaction,
            ownsConnection: false,
            ownsTransaction: false,
            suppressedScope: null);

        try
        {
            TResult result = await action(context, cancellationToken).ConfigureAwait(false);
            await context.CommitAsync(cancellationToken).ConfigureAwait(false);
            scope.Complete();
            return result;
        }
        catch
        {
            await context.SafeRollbackAsync().ConfigureAwait(false);
            throw;
        }
    }
}
