using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IDeadLetterQueueStore"/>.
/// </summary>
internal sealed class SqlDeadLetterQueueStore : IDeadLetterQueueStore
{
    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlDeadLetterQueueStore(IBrokerTransactionFactory transactionFactory)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
    }

    public Task<IReadOnlyList<DeadLetterQueueEntry>> PeekAsync(
        string schemaName,
        string deadLetterQueueName,
        string deadLetterMessageTypeUri,
        int maxCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deadLetterQueueName);
        ArgumentException.ThrowIfNullOrWhiteSpace(deadLetterMessageTypeUri);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        string qualifiedDlq = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, deadLetterQueueName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<DeadLetterQueueEntry>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var entries = new List<DeadLetterQueueEntry>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT TOP (@maxCount)
                         conversation_handle,
                         message_sequence_number,
                         message_type_name,
                         message_body
                     FROM {qualifiedDlq}
                     WHERE message_type_name = @dlqMessageType
                     ORDER BY queuing_order ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@maxCount", SqlDbType.Int) { Value = maxCount });
                cmd.Parameters.Add(new SqlParameter("@dlqMessageType", SqlDbType.NVarChar, 256)
                {
                    Value = deadLetterMessageTypeUri,
                });

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    Guid handle = reader.GetGuid(0);
                    long seq = reader.GetInt64(1);
                    string msgTypeName = reader.GetString(2);
                    byte[] body = reader.IsDBNull(3) ? [] : reader.GetFieldValue<byte[]>(3);

                    if (!string.Equals(msgTypeName, deadLetterMessageTypeUri, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    entries.Add(new DeadLetterQueueEntry(handle, seq, msgTypeName, body));
                }

                return entries;
            },
            cancellationToken);
    }
}
