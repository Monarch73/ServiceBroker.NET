using System.Data;
using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Claims pending outbox rows on PostgreSQL using a single-round-trip
/// <c>UPDATE ... FROM (... FOR UPDATE SKIP LOCKED) ... RETURNING</c> statement.
/// </summary>
public sealed class PostgresOutboxLockStrategy : IOutboxLockStrategy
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
            DbType.DateTime,
            cancellationToken);
    }

    internal static string BuildClaimSql(DbContext dbContext)
    {
        OutboxTableMetadata metadata = EfCoreRelationalMetadataHelper.ResolveOutboxTableMetadata(dbContext);
        string returningColumns = string.Join(", ", metadata.OrderedColumns.Select(static c => $"o.{c}"));

        return $"""
            UPDATE {metadata.QualifiedTableName} AS o
            SET {metadata.LockIdColumn} = {EfCoreRelationalMetadataHelper.LockIdParameterName},
                {metadata.LockedUntilUtcColumn} = {EfCoreRelationalMetadataHelper.LockedUntilParameterName}
            FROM (
                SELECT {metadata.SequenceNumberColumn}
                FROM {metadata.QualifiedTableName}
                WHERE {metadata.DeliveredAtUtcColumn} IS NULL
                  AND ({metadata.NextAttemptAtUtcColumn} IS NULL OR {metadata.NextAttemptAtUtcColumn} <= {EfCoreRelationalMetadataHelper.NowParameterName})
                  AND ({metadata.LockedUntilUtcColumn} IS NULL OR {metadata.LockedUntilUtcColumn} <= {EfCoreRelationalMetadataHelper.NowParameterName})
                ORDER BY {metadata.SequenceNumberColumn} ASC
                LIMIT {EfCoreRelationalMetadataHelper.LimitParameterName}
                FOR UPDATE SKIP LOCKED
            ) AS c
            WHERE o.{metadata.SequenceNumberColumn} = c.{metadata.SequenceNumberColumn}
            RETURNING {returningColumns};
            """;
    }
}
