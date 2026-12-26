using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

internal static class EfCoreSagaMetadataHelper
{
    internal const string DisplayParameterPlaceholder = "@p0";
    internal const string FromSqlParameterPlaceholder = "{0}";
    private static readonly TimeSpan RollbackTimeout = TimeSpan.FromSeconds(2);

    internal static async Task SafeRollbackAsync(
        IDbContextTransaction transaction,
        Action<Exception>? onError = null)
    {
        try
        {
            using var rollbackCts = new CancellationTokenSource(RollbackTimeout);
            await transaction.RollbackAsync(rollbackCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            onError?.Invoke(ex);
        }
    }

    /// <summary>
    /// Validates in-memory that <typeparamref name="TState"/> is mapped on <paramref name="dbContext"/>
    /// without opening a database connection.
    /// </summary>
    internal static void EnsureSagaModelConfigured<TState, TDbContext>(DbContext dbContext)
        where TState : class, ISagaState
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        if (dbContext.Model.FindEntityType(typeof(TState)) is null)
        {
            throw new ServiceBrokerConfigurationException(
                $"Saga state entity '{typeof(TState).Name}' is not mapped on DbContext '{typeof(TDbContext).Name}'. " +
                $"Call 'modelBuilder.AddServiceBrokerSagaState<{typeof(TState).Name}>()' or apply a 'SagaClassMap<{typeof(TState).Name}>' inside OnModelCreating.");
        }
    }

    internal static (string QualifiedTableName, string CorrelationIdColumn) ResolveTableAndKey<TState>(DbContext dbContext)
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        IEntityType entityType = dbContext.Model.FindEntityType(typeof(TState))
            ?? throw new ServiceBrokerConfigurationException(
                $"Saga state entity '{typeof(TState).Name}' is not mapped on DbContext '{dbContext.GetType().Name}'. " +
                $"Call 'modelBuilder.AddServiceBrokerSagaState<{typeof(TState).Name}>()' or apply a 'SagaClassMap<{typeof(TState).Name}>' inside OnModelCreating.");

        string tableName = entityType.GetTableName()
            ?? throw new ServiceBrokerConfigurationException(
                $"Saga state entity '{typeof(TState).Name}' on DbContext '{dbContext.GetType().Name}' is not mapped to a relational table.");

        string? schema = entityType.GetSchema();
        StoreObjectIdentifier storeObject = StoreObjectIdentifier.Table(tableName, schema);
        ISqlGenerationHelper sqlHelper = dbContext.Database.GetService<ISqlGenerationHelper>();

        string qualifiedTable = string.IsNullOrEmpty(schema)
            ? sqlHelper.DelimitIdentifier(tableName)
            : $"{sqlHelper.DelimitIdentifier(schema)}.{sqlHelper.DelimitIdentifier(tableName)}";

        IProperty correlationProperty = entityType.FindProperty(nameof(ISagaState.CorrelationId))
            ?? throw new ServiceBrokerConfigurationException(
                $"Property '{nameof(ISagaState.CorrelationId)}' is missing from saga state entity '{typeof(TState).Name}' on DbContext '{dbContext.GetType().Name}'.");

        string correlationColumnName = correlationProperty.GetColumnName(storeObject)
            ?? throw new ServiceBrokerConfigurationException(
                $"Property '{nameof(ISagaState.CorrelationId)}' on saga state entity '{typeof(TState).Name}' is not mapped to a relational column.");

        return (qualifiedTable, sqlHelper.DelimitIdentifier(correlationColumnName));
    }

    internal static async Task<TState?> ExecuteLockQueryAsync<TState>(
        DbContext dbContext,
        string sql,
        Guid correlationId,
        CancellationToken cancellationToken)
        where TState : class, ISagaState
    {
        // Materialize directly via ToListAsync so EF Core executes the locking SQL verbatim
        // without wrapping provider hints/FOR UPDATE inside a composable subquery.
        List<TState> rows = await dbContext.Set<TState>()
            .FromSqlRaw(sql, correlationId)
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);

        if (rows.Count > 1)
        {
            throw new InvalidOperationException(
                $"Expected at most one row for saga '{typeof(TState).Name}' with CorrelationId '{correlationId}', but found {rows.Count}.");
        }

        return rows.Count == 0 ? null : rows[0];
    }
}
