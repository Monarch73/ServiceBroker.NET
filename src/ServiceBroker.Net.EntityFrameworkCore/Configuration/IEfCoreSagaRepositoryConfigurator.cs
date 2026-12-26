using System.Data;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Fluent configurator for <c>EntityFrameworkSagaRepository&lt;TState, TDbContext&gt;</c>.
/// </summary>
public interface IEfCoreSagaRepositoryConfigurator
{
    /// <summary>
    /// Gets or sets the concurrency control mode (<see cref="SagaConcurrencyMode.Optimistic"/> or
    /// <see cref="SagaConcurrencyMode.Pessimistic"/>).
    /// </summary>
    SagaConcurrencyMode ConcurrencyMode { get; set; }

    /// <summary>
    /// Gets or sets the transaction isolation level used when the repository owns its database transaction.
    /// </summary>
    IsolationLevel IsolationLevel { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of retry attempts after an optimistic concurrency conflict
    /// or initial-insert primary-key race.
    /// </summary>
    int MaxConcurrencyRetries { get; set; }

    /// <summary>
    /// Gets or sets the base backoff delay applied before retrying after a concurrency conflict.
    /// </summary>
    TimeSpan RetryBaseDelay { get; set; }

    /// <summary>
    /// Gets or sets the maximum backoff delay cap applied when retrying after a concurrency conflict.
    /// </summary>
    TimeSpan RetryMaxDelay { get; set; }

    /// <summary>
    /// Configures the SQL Server <c>WITH (UPDLOCK, ROWLOCK)</c> pessimistic row-locking strategy.
    /// </summary>
    /// <returns>This configurator for fluent chaining.</returns>
    IEfCoreSagaRepositoryConfigurator UseSqlServer();

    /// <summary>
    /// Configures the PostgreSQL <c>FOR UPDATE</c> pessimistic row-locking strategy.
    /// </summary>
    /// <returns>This configurator for fluent chaining.</returns>
    IEfCoreSagaRepositoryConfigurator UsePostgres();

    /// <summary>
    /// Configures the provider-agnostic EF Core LINQ loading strategy backed by optimistic <c>Version</c> concurrency.
    /// </summary>
    /// <returns>This configurator for fluent chaining.</returns>
    IEfCoreSagaRepositoryConfigurator UseGenericLocking();

    /// <summary>
    /// Configures a custom pessimistic saga lock strategy type implementing <see cref="ISagaLockStrategy"/>.
    /// </summary>
    /// <typeparam name="TStrategy">The custom lock strategy type.</typeparam>
    /// <returns>This configurator for fluent chaining.</returns>
    IEfCoreSagaRepositoryConfigurator UseLockStrategy<TStrategy>()
        where TStrategy : class, ISagaLockStrategy;
}
