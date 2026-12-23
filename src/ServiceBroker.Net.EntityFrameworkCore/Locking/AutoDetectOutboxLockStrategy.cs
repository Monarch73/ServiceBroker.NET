using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

/// <summary>
/// Automatically selects <see cref="SqlServerOutboxLockStrategy"/>, <see cref="PostgresOutboxLockStrategy"/>,
/// or <see cref="GenericOutboxLockStrategy"/> based on <c>dbContext.Database.ProviderName</c>.
/// </summary>
public sealed class AutoDetectOutboxLockStrategy : IOutboxLockStrategy
{
    internal const string SqlServerProviderName = "Microsoft.EntityFrameworkCore.SqlServer";
    internal const string PostgresProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";

    private static readonly SqlServerOutboxLockStrategy SqlServerStrategy = new();
    private static readonly PostgresOutboxLockStrategy PostgresStrategy = new();
    private static readonly GenericOutboxLockStrategy GenericStrategy = new();

    /// <inheritdoc />
    public Task<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
        DbContext dbContext,
        Guid lockId,
        int limit,
        DateTime nowUtc,
        DateTime lockedUntilUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        IOutboxLockStrategy resolved = ResolveStrategy(dbContext.Database.ProviderName);
        return resolved.ClaimPendingBatchAsync(dbContext, lockId, limit, nowUtc, lockedUntilUtc, cancellationToken);
    }

    internal static IOutboxLockStrategy ResolveStrategy(string? providerName)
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
