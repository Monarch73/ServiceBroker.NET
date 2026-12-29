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
    private const int MaxBrokerIdentifierLength = 256;

    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlDeadLetterQueueStore(IBrokerTransactionFactory transactionFactory)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
    }

    public Task<DeadLetterPeekBatch> PeekAsync(
        string schemaName,
        string deadLetterQueueName,
        string deadLetterMessageTypeUri,
        int maxMatches,
        int maxScanCount,
        long maxScanBytes,
        Func<DeadLetterQueueEntry, bool>? predicate = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deadLetterQueueName);
        ArgumentException.ThrowIfNullOrWhiteSpace(deadLetterMessageTypeUri);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxMatches);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxScanCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxScanBytes);

        string qualifiedDlq = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, deadLetterQueueName);
        long topCount = (long)maxScanCount + 1;

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var entries = new List<DeadLetterQueueEntry>();
                int scanned = 0;
                long scannedBytes = 0;
                bool hasMore = false;

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT TOP (@topCount)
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
                cmd.Parameters.Add(new SqlParameter("@topCount", SqlDbType.BigInt) { Value = topCount });
                cmd.Parameters.Add(new SqlParameter("@dlqMessageType", SqlDbType.NVarChar, MaxBrokerIdentifierLength)
                {
                    Value = deadLetterMessageTypeUri,
                });

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    string msgTypeName = reader.GetString(2);
                    // Guard with ordinal comparison against case-insensitive SQL Server database collations.
                    if (!string.Equals(msgTypeName, deadLetterMessageTypeUri, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    if (entries.Count >= maxMatches || scanned >= maxScanCount)
                    {
                        hasMore = true;
                        break;
                    }

                    Guid handle = reader.GetGuid(0);
                    long seq = reader.GetInt64(1);
                    byte[] body = reader.IsDBNull(3) ? [] : reader.GetFieldValue<byte[]>(3);

                    long bodyBytes = body.LongLength;
                    if (scanned > 0 && (bodyBytes > maxScanBytes || scannedBytes > maxScanBytes - bodyBytes))
                    {
                        hasMore = true;
                        break;
                    }

                    scanned++;
                    scannedBytes += bodyBytes;

                    var entry = new DeadLetterQueueEntry(handle, seq, msgTypeName, body);
                    if (predicate is null || predicate(entry))
                    {
                        entries.Add(entry);
                    }
                }

                return new DeadLetterPeekBatch(entries, scanned, hasMore);
            },
            cancellationToken);
    }

    public async Task<bool> ServiceExistsAsync(
        IBrokerTransactionContext transaction,
        string serviceUri,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceUri);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        await using var cmd = new SqlCommand(
            """
            SELECT CASE
                WHEN EXISTS (SELECT 1 FROM sys.services WHERE [name] = @serviceUri)
                  OR ISNULL(HAS_PERMS_BY_NAME(N'[' + REPLACE(@serviceUri, N']', N']]') + N']', N'SERVICE', N'SEND'), 0) = 1
                THEN 1
                ELSE 0
            END;
            """,
            sqlTx.Connection,
            sqlTx.Transaction);
        cmd.Parameters.Add(new SqlParameter("@serviceUri", SqlDbType.NVarChar, MaxBrokerIdentifierLength)
        {
            Value = serviceUri,
        });

        object? result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return result is int found && found == 1;
    }
}
