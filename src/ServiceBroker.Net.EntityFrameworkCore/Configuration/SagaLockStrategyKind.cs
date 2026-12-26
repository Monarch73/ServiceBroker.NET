namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Identifies the pessimistic row-locking strategy configured for an EF Core saga repository.
/// </summary>
public enum SagaLockStrategyKind
{
    /// <summary>Automatically selects a strategy based on the active EF Core database provider name.</summary>
    AutoDetect = 0,

    /// <summary>Uses SQL Server <c>WITH (UPDLOCK, ROWLOCK)</c> row locking.</summary>
    SqlServer = 1,

    /// <summary>Uses PostgreSQL <c>FOR UPDATE</c> row locking.</summary>
    Postgres = 2,

    /// <summary>Uses provider-agnostic EF Core LINQ loading backed by optimistic <c>Version</c> concurrency.</summary>
    Generic = 3,

    /// <summary>Uses a caller-supplied custom lock strategy type implementing <c>ISagaLockStrategy</c>.</summary>
    Custom = 4,
}
