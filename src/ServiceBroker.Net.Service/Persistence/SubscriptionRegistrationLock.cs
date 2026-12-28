using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Application lock that keeps replacing a subscriber's bindings atomic for concurrent registrations and for readers of
/// the whole table. It is always the first lock of its transaction, so it cannot deadlock with row locks, and it needs no
/// permission beyond membership in <c>public</c>.
/// </summary>
internal static class SubscriptionRegistrationLock
{
    private const int CommandTimeoutSeconds = 30;

    /// <summary>
    /// Serializes a registration until its transaction ends. Several instances of an endpoint usually start together, and
    /// their interleaved deletes and inserts would otherwise deadlock or leave a mix of binding sets.
    /// </summary>
    public static Task AcquireForRegistrationAsync(SqlBrokerTransactionContext transaction, string tableName, CancellationToken cancellationToken) =>
        AcquireAsync(transaction, tableName, "Exclusive", cancellationToken);

    /// <summary>
    /// Waits for a running registration. A scan that overlaps one could otherwise miss both the old and the new row.
    /// </summary>
    public static Task AcquireForReadAsync(SqlBrokerTransactionContext transaction, string tableName, CancellationToken cancellationToken) =>
        AcquireAsync(transaction, tableName, "Shared", cancellationToken);

    /// <summary>
    /// Releases the shared transaction-scoped registration lock immediately after a read on a caller transaction
    /// when the transaction is still active and committable (<c>XACT_STATE() = 1</c>).
    /// </summary>
    public static async Task ReleaseAfterReadAsync(SqlBrokerTransactionContext transaction, string tableName, CancellationToken cancellationToken)
    {
        if (await SavepointTransactionManager.QueryXactStateAsync(transaction.Connection, transaction.Transaction, cancellationToken).ConfigureAwait(false) != 1)
        {
            return;
        }

        await using var cmd = new SqlCommand("sp_releaseapplock", transaction.Connection, transaction.Transaction)
        {
            CommandType = CommandType.StoredProcedure,
            CommandTimeout = CommandTimeoutSeconds,
        };
        cmd.Parameters.Add(new SqlParameter("@Resource", SqlDbType.NVarChar, 255) { Value = TopologyModel.FormatSubscriptionRegistrationLockResource(tableName) });
        cmd.Parameters.Add(new SqlParameter("@LockOwner", SqlDbType.VarChar, 32) { Value = "Transaction" });
        cmd.Parameters.Add(new SqlParameter("@DbPrincipal", SqlDbType.NVarChar, 128) { Value = "public" });
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task AcquireAsync(
        SqlBrokerTransactionContext transaction,
        string tableName,
        string lockMode,
        CancellationToken cancellationToken)
    {
        await using var cmd = new SqlCommand("sp_getapplock", transaction.Connection, transaction.Transaction)
        {
            CommandType = CommandType.StoredProcedure,
            CommandTimeout = CommandTimeoutSeconds,
        };
        cmd.Parameters.Add(new SqlParameter("@Resource", SqlDbType.NVarChar, 255) { Value = TopologyModel.FormatSubscriptionRegistrationLockResource(tableName) });
        cmd.Parameters.Add(new SqlParameter("@LockMode", SqlDbType.VarChar, 32) { Value = lockMode });
        cmd.Parameters.Add(new SqlParameter("@LockOwner", SqlDbType.VarChar, 32) { Value = "Transaction" });
        cmd.Parameters.Add(new SqlParameter("@LockTimeout", SqlDbType.Int) { Value = TopologyModel.SubscriptionRegistrationLockTimeoutMs });
        cmd.Parameters.Add(new SqlParameter("@DbPrincipal", SqlDbType.NVarChar, 128) { Value = "public" });
        SqlParameter returnCode = cmd.Parameters.Add(new SqlParameter("@ReturnCode", SqlDbType.Int) { Direction = ParameterDirection.ReturnValue });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        if ((int)returnCode.Value < 0)
        {
            throw new BrokerUnavailableException(
                $"The {lockMode.ToLowerInvariant()} subscription registration lock was not granted within {TopologyModel.SubscriptionRegistrationLockTimeoutMs} ms (sp_getapplock returned {returnCode.Value}). Try again.");
        }
    }
}
