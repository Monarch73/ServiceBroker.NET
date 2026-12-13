using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IDelayedRetryStore"/> backed by <c>[sb].[DelayedRetryState]</c>.
/// </summary>
internal sealed class SqlDelayedRetryStore : IDelayedRetryStore
{
    public async Task InsertAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        string targetService,
        string? partitionKey,
        ReadOnlyMemory<byte> envelopeBody,
        DateTime scheduledAtUtc,
        DateTime dueAtUtc,
        int attemptNumber,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetService);
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DelayedRetryStateTableName);

        await using var insertCmd = new SqlCommand(
            $"""
             INSERT INTO {tableName}
                 ([ConversationHandle], [TargetService], [PartitionKey], [EnvelopeBody], [ScheduledAtUtc], [DueAtUtc], [AttemptNumber])
             VALUES
                 (@handle, @targetService, @partitionKey, @envelopeBody, @scheduledAt, @dueAt, @attemptNumber);
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        insertCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });
        insertCmd.Parameters.Add(new SqlParameter("@targetService", SqlDbType.NVarChar, 256) { Value = targetService });
        insertCmd.Parameters.Add(new SqlParameter("@partitionKey", SqlDbType.NVarChar, 256) { Value = (object?)partitionKey ?? DBNull.Value });
        insertCmd.Parameters.Add(new SqlParameter("@envelopeBody", SqlDbType.VarBinary, -1) { Value = envelopeBody.ToArray() });
        insertCmd.Parameters.Add(new SqlParameter("@scheduledAt", SqlDbType.DateTime2, 3) { Value = scheduledAtUtc });
        insertCmd.Parameters.Add(new SqlParameter("@dueAt", SqlDbType.DateTime2, 3) { Value = dueAtUtc });
        insertCmd.Parameters.Add(new SqlParameter("@attemptNumber", SqlDbType.Int) { Value = attemptNumber });

        await insertCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<DelayedRetryEntry?> DeleteAndReturnAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid conversationHandle,
        CancellationToken cancellationToken = default)
    {
        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.DelayedRetryStateTableName);

        await using var deleteCmd = new SqlCommand(
            $"""
             DELETE FROM {tableName}
             OUTPUT DELETED.[TargetService], DELETED.[PartitionKey], DELETED.[EnvelopeBody]
             WHERE [ConversationHandle] = @handle;
             """,
            sqlTx.Connection,
            sqlTx.Transaction);
        deleteCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = conversationHandle });

        await using SqlDataReader reader = await deleteCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        string targetService = reader.GetString(0);
        string? partitionKey = await reader.IsDBNullAsync(1, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(1);
        byte[] envelopeBody = reader.GetFieldValue<byte[]>(2);
        return new DelayedRetryEntry(targetService, partitionKey, envelopeBody);
    }
}
