using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// SQL Server implementation of <see cref="IBrokerConnectionSession"/> managing a persistent open <see cref="SqlConnection"/>.
/// </summary>
internal sealed class SqlBrokerConnectionSession : IBrokerConnectionSession
{
    private readonly SqlConnection _connection;

    internal SqlBrokerConnectionSession(SqlConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        _connection = connection;
    }

    public bool IsOpen => _connection.State == ConnectionState.Open;

    public async ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default)
    {
        var transaction = (SqlTransaction)await _connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);
        return new SqlBrokerTransactionContext(_connection, transaction, ownsConnection: false, ownsTransaction: true);
    }

    public void ClearPoolOnTransientError(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (SqlTransientErrorDetector.ShouldClearConnectionPool(exception))
        {
            try
            {
                SqlConnection.ClearPool(_connection);
            }
            catch (InvalidOperationException)
            {
                // Best-effort pool scrub on broken socket.
            }
        }
    }

    public ValueTask DisposeAsync() => _connection.DisposeAsync();
}
