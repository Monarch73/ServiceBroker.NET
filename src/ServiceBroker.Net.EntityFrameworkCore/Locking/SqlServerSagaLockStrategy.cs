using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Loads saga state rows on SQL Server using tracked <c>WITH (UPDLOCK, ROWLOCK)</c> row locks.
/// </summary>
public sealed class SqlServerSagaLockStrategy : ISagaLockStrategy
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
        return $"SELECT * FROM {qualifiedTable} WITH (UPDLOCK, ROWLOCK) WHERE {correlationIdColumn} = {parameterPlaceholder}";
    }
}
