using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IDynamicReplyTopologyStore"/> delegating DDL generation to
/// <see cref="TopologyScriptGenerator"/>.
/// </summary>
internal sealed class SqlDynamicReplyTopologyStore : IDynamicReplyTopologyStore
{
    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlDynamicReplyTopologyStore(IBrokerTransactionFactory transactionFactory)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
    }

    public Task CreateDynamicReplyEndpointAsync(
        string schemaName,
        string queueName,
        string serviceUri,
        string contractUri,
        CancellationToken cancellationToken = default)
    {
        IReadOnlyList<string> statements = TopologyScriptGenerator.GenerateDynamicReplyCreateStatements(
            schemaName,
            queueName,
            serviceUri,
            contractUri);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                foreach (string statement in statements)
                {
                    await using var cmd = new SqlCommand(statement, sqlTx.Connection, sqlTx.Transaction);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            },
            cancellationToken);
    }

    public async Task TryDropDynamicReplyEndpointAsync(
        string schemaName,
        string queueName,
        string serviceUri,
        CancellationToken cancellationToken = default)
    {
        string dropScript = TopologyScriptGenerator.GenerateDynamicReplyDropStatement(
            schemaName,
            queueName,
            serviceUri);

        try
        {
            await _transactionFactory.ExecuteAutonomousAsync(
                async (tx, ct) =>
                {
                    SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                    await using var cmd = new SqlCommand(dropScript, sqlTx.Connection, sqlTx.Transaction);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                },
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException or OperationCanceledException)
        {
            // Best-effort cleanup on host shutdown.
        }
    }
}
