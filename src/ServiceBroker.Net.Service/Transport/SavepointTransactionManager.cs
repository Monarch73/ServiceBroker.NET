using System.Globalization;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Manages per-message SQL Server transaction savepoints (<c>SAVE TRANSACTION sb_msg_i</c> /
/// <c>ROLLBACK TRANSACTION sb_msg_i</c>) and <c>XACT_STATE()</c> doomed-transaction detection (<c>SPEC-07</c> Section 4, <c>ADR-008</c>).
/// </summary>
public static class SavepointTransactionManager
{
    private const int ActiveCommittableXactState = 1;
    private const int DoomedXactState = -1;

    /// <summary>
    /// Ensures <c>SET XACT_ABORT OFF</c> on a receive worker connection so ordinary SQL errors keep
    /// <c>XACT_STATE() = 1</c> and permit savepoint rollbacks (<c>SPEC-07</c> §4.1).
    /// </summary>
    public static async Task EnsureXactAbortOffAsync(SqlConnection connection, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var cmd = new SqlCommand("SET XACT_ABORT OFF;", connection);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates a named SQL transaction savepoint (<c>SAVE TRANSACTION [sb_msg_i]</c>) inside <paramref name="transaction"/>.
    /// </summary>
    public static async Task SaveAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string savepointName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        string validName = SqlIdentifierValidator.ValidateSqlObjectName(savepointName);
        string escaped = SqlIdentifierValidator.EscapeBracketIdentifier(validName);

        await using var cmd = new SqlCommand($"SAVE TRANSACTION {escaped};", connection, transaction);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Checks <c>XACT_STATE()</c> and rolls back to <paramref name="savepointName"/> when the transaction is active and committable (<c>1</c>).
    /// Returns <see langword="false"/> if the transaction is doomed (<c>-1</c>) or inactive (<c>0</c>) so the caller performs a full rollback cleanly
    /// instead of hitting SQL error <c>3931</c> (<c>SPEC-07</c> §4.1).
    /// </summary>
    public static async Task<bool> TryRollbackToSavepointAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        string savepointName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        string validName = SqlIdentifierValidator.ValidateSqlObjectName(savepointName);
        string escaped = SqlIdentifierValidator.EscapeBracketIdentifier(validName);

        int xactState = await QueryXactStateAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        if (xactState != ActiveCommittableXactState)
        {
            return false;
        }

        await using var cmd = new SqlCommand($"ROLLBACK TRANSACTION {escaped};", connection, transaction);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Queries SQL Server's <c>XACT_STATE()</c> (<c>1</c> = active committable, <c>-1</c> = doomed uncommittable, <c>0</c> = no active transaction).
    /// </summary>
    public static async Task<int> QueryXactStateAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        try
        {
            await using var cmd = new SqlCommand("SELECT XACT_STATE();", connection, transaction);
            object? result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return Convert.ToInt32(result, CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
        {
            return DoomedXactState;
        }
    }
}
