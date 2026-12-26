using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Loads saga state rows on PostgreSQL using tracked <c>SELECT ... FOR UPDATE</c> row locks.
/// </summary>
public sealed class PostgresSagaLockStrategy : ISagaLockStrategy
{
    /// <inheritdoc />
    public Task<TState?> LoadForUpdateAsync<TState>(
        DbContext dbContext,
        Guid correlationId,
        CancellationToken cancellationToken = default)
        where TState : class, ISagaState
    {
        string sql = BuildLoadForUpdateSql<TState>(dbContext, EfCoreSagaMetadataHelper.FromSqlParameterPlaceholder);
        return EfCoreSagaMetadataHelper.ExecuteLockQueryAsync<TState>(dbContext, sql, correlationId, cancellationToken);
    }

    internal static string BuildLoadForUpdateSql<TState>(
        DbContext dbContext,
        string parameterPlaceholder = EfCoreSagaMetadataHelper.DisplayParameterPlaceholder)
        where TState : class, ISagaState
    {
        (string qualifiedTable, string correlationIdColumn) = EfCoreSagaMetadataHelper.ResolveTableAndKey<TState>(dbContext);
        return $"SELECT * FROM {qualifiedTable} WHERE {correlationIdColumn} = {parameterPlaceholder} FOR UPDATE";
    }
}
