using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Automatically selects <see cref="SqlServerSagaLockStrategy"/>, <see cref="PostgresSagaLockStrategy"/>,
/// or <see cref="GenericSagaLockStrategy"/> based on <c>dbContext.Database.ProviderName</c>.
/// </summary>
public sealed class AutoDetectSagaLockStrategy : ISagaLockStrategy
{
    internal const string SqlServerProviderName = "Microsoft.EntityFrameworkCore.SqlServer";
    internal const string PostgresProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";

    private static readonly SqlServerSagaLockStrategy SqlServerStrategy = new();
    private static readonly PostgresSagaLockStrategy PostgresStrategy = new();
    private static readonly GenericSagaLockStrategy GenericStrategy = new();

    /// <inheritdoc />
    public Task<TState?> LoadForUpdateAsync<TState>(
        DbContext dbContext,
        Guid correlationId,
        CancellationToken cancellationToken = default)
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        ISagaLockStrategy resolved = ResolveStrategy(dbContext.Database.ProviderName);
        return resolved.LoadForUpdateAsync<TState>(dbContext, correlationId, cancellationToken);
    }

    internal static ISagaLockStrategy ResolveStrategy(string? providerName)
    {
        if (string.Equals(providerName, SqlServerProviderName, StringComparison.OrdinalIgnoreCase))
        {
            return SqlServerStrategy;
        }

        if (string.Equals(providerName, PostgresProviderName, StringComparison.OrdinalIgnoreCase))
        {
            return PostgresStrategy;
        }

        return GenericStrategy;
    }
}
