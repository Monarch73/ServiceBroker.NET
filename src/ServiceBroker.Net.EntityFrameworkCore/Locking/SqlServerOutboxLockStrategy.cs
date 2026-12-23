using System.Data;
using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Claims pending outbox rows on SQL Server using a single-round-trip CTE with
/// <c>UPDLOCK, READPAST, ROWLOCK</c> hints and <c>OUTPUT INSERTED</c>.
/// </summary>
public sealed class SqlServerOutboxLockStrategy : IOutboxLockStrategy
{
    /// <inheritdoc />
    public Task<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
        DbContext dbContext,
        Guid lockId,
        int limit,
        DateTime nowUtc,
        DateTime lockedUntilUtc,
        CancellationToken cancellationToken = default)
    {
        string sql = BuildClaimSql(dbContext);
        return EfCoreRelationalMetadataHelper.ExecuteClaimQueryAsync(
            dbContext,
            sql,
            lockId,
            limit,
            nowUtc,
            lockedUntilUtc,
            DbType.DateTime2,
            cancellationToken);
    }

    internal static string BuildClaimSql(DbContext dbContext)
    {
        OutboxTableMetadata metadata = EfCoreRelationalMetadataHelper.ResolveOutboxTableMetadata(dbContext);
        string selectColumns = string.Join(", ", metadata.OrderedColumns);
        string insertedColumns = string.Join(", ", metadata.OrderedColumns.Select(static c => $"INSERTED.{c}"));

        return $"""
            ;WITH cte AS (
                SELECT TOP ({EfCoreRelationalMetadataHelper.LimitParameterName}) {selectColumns}
                FROM {metadata.QualifiedTableName} WITH (UPDLOCK, READPAST, ROWLOCK)
                WHERE {metadata.DeliveredAtUtcColumn} IS NULL
                  AND ({metadata.NextAttemptAtUtcColumn} IS NULL OR {metadata.NextAttemptAtUtcColumn} <= {EfCoreRelationalMetadataHelper.NowParameterName})
                  AND ({metadata.LockedUntilUtcColumn} IS NULL OR {metadata.LockedUntilUtcColumn} <= {EfCoreRelationalMetadataHelper.NowParameterName})
                ORDER BY {metadata.SequenceNumberColumn} ASC
            )
            UPDATE cte
            SET {metadata.LockIdColumn} = {EfCoreRelationalMetadataHelper.LockIdParameterName},
                {metadata.LockedUntilUtcColumn} = {EfCoreRelationalMetadataHelper.LockedUntilParameterName}
            OUTPUT {insertedColumns};
            """;
    }
}
