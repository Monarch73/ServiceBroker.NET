namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Identifies the outbox row-claiming lock strategy configured for a <c>DbContext</c>.
/// </summary>
public enum OutboxLockStrategyKind
{
    /// <summary>Automatically selects a strategy based on the active EF Core database provider name.</summary>
    AutoDetect = 0,

    /// <summary>Uses SQL Server <c>UPDLOCK, READPAST, ROWLOCK</c> single-round-trip CTE claiming.</summary>
    SqlServer = 1,

    /// <summary>Uses PostgreSQL <c>FOR UPDATE SKIP LOCKED</c> single-round-trip claiming.</summary>
    Postgres = 2,

    /// <summary>Uses provider-agnostic EF Core LINQ candidate selection and conditional <c>ExecuteUpdateAsync</c>.</summary>
    Generic = 3,

    /// <summary>Uses a caller-supplied custom lock strategy type implementing <c>IOutboxLockStrategy</c>.</summary>
    Custom = 4,
}
