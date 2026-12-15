using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IDialogMaintenanceStore"/>.
/// </summary>
internal sealed class SqlDialogMaintenanceStore : IDialogMaintenanceStore
{
    private const int MaxDialogLifetimeSeconds = int.MaxValue;
    private const int DefaultLifetimeDetectionHorizonYears = 50;
    private const string SqlMinValidSecurityTimestamp = "1900-01-02";
    private const string SqlMaxDateTimeLiteral = "9999-12-31";

    public async Task<IReadOnlyList<Guid>> CleanupStaleDialogsAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        string servicePrefix,
        int olderThanMinutes,
        int maxDialogs,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(servicePrefix);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(olderThanMinutes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxDialogs);

        SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(transaction);
        string dialogPoolTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            schemaName,
            TopologyModel.DialogPoolTableName);
        string normalizedPrefix = servicePrefix.EndsWith('/') ? servicePrefix : $"{servicePrefix}/";

        string selectStaleDialogsSql = string.Create(
            CultureInfo.InvariantCulture,
            $"""
             SELECT TOP (@maxDialogs) ce.conversation_handle
             FROM sys.conversation_endpoints AS ce
             LEFT JOIN {dialogPoolTable} AS dp ON dp.[ConversationHandle] = ce.conversation_handle
             WHERE LEFT(ce.far_service, LEN(@servicePrefix)) = @servicePrefix
               AND ce.state IN ('ER', 'DI', 'DO')
               AND (
                   (dp.[ConversationHandle] IS NOT NULL AND dp.[CreatedAtUtc] < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                   OR (dp.[ConversationHandle] IS NULL AND (
                       (ce.security_timestamp > CAST('{SqlMinValidSecurityTimestamp}' AS DATETIME) AND ce.security_timestamp < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                       OR ce.lifetime < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                       OR (CASE WHEN ce.lifetime > DATEADD(YEAR, {DefaultLifetimeDetectionHorizonYears}, SYSUTCDATETIME()) THEN DATEADD(SECOND, -{MaxDialogLifetimeSeconds}, ce.lifetime) ELSE CAST('{SqlMaxDateTimeLiteral}' AS DATETIME) END) < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                   ))
               );
             """);

        var staleHandles = new List<Guid>();
        await using (var selectCmd = new SqlCommand(
            selectStaleDialogsSql,
            sqlTx.Connection,
            sqlTx.Transaction))
        {
            selectCmd.Parameters.Add(new SqlParameter("@maxDialogs", SqlDbType.Int) { Value = maxDialogs });
            selectCmd.Parameters.Add(new SqlParameter("@servicePrefix", SqlDbType.NVarChar, 256) { Value = normalizedPrefix });
            selectCmd.Parameters.Add(new SqlParameter("@olderThanMinutes", SqlDbType.Int) { Value = olderThanMinutes });

            await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                staleHandles.Add(reader.GetGuid(0));
            }
        }

        var cleanedHandles = new List<Guid>(staleHandles.Count);
        foreach (Guid handle in staleHandles)
        {
            // Explicitly gated administrative recovery ONLY (ADR-003, ADR-012; never called from automated messaging runtime)
            try
            {
                await using var cleanupCmd = new SqlCommand("END CONVERSATION @handle WITH CLEANUP;", sqlTx.Connection, sqlTx.Transaction);
                cleanupCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = handle });
                await cleanupCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                cleanedHandles.Add(handle);
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Dialog already closed/cleaned concurrently before cleanup executed.
            }
        }

        return cleanedHandles;
    }
}
