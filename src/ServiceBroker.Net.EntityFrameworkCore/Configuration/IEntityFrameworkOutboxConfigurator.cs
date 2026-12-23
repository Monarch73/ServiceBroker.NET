using System.Data;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Fluent configurator for the EF Core transactional outbox and consumer inbox integration.
/// </summary>
public interface IEntityFrameworkOutboxConfigurator
{
    /// <summary>Gets or sets the polling delay between outbox delivery sweeps when idle.</summary>
    TimeSpan QueryDelay { get; set; }

    /// <summary>Gets or sets the maximum number of pending outbox messages claimed per poll cycle.</summary>
    int QueryMessageLimit { get; set; }

    /// <summary>Gets or sets the lease duration assigned when claiming pending outbox messages.</summary>
    TimeSpan LockDuration { get; set; }

    /// <summary>Gets or sets how long processed consumer inbox records are retained for duplicate detection.</summary>
    TimeSpan DuplicateDetectionWindow { get; set; }

    /// <summary>
    /// Gets or sets how long delivered outbox messages are retained before cleanup.
    /// Set to <see langword="null"/> to disable delivered outbox message purging.
    /// </summary>
    TimeSpan? OutboxRetentionWindow { get; set; }

    /// <summary>Gets or sets the interval between background inbox and outbox cleanup sweeps.</summary>
    TimeSpan InboxCleanupInterval { get; set; }

    /// <summary>Gets or sets the maximum number of rows purged in a single cleanup batch.</summary>
    int CleanupBatchSize { get; set; }

    /// <summary>Gets or sets the base exponential backoff delay applied after a failed delivery attempt.</summary>
    TimeSpan DeliveryRetryBaseDelay { get; set; }

    /// <summary>Gets or sets the maximum exponential backoff delay cap for failed delivery attempts.</summary>
    TimeSpan DeliveryRetryMaxDelay { get; set; }

    /// <summary>Gets or sets the transaction isolation level used by the consumer inbox filter.</summary>
    IsolationLevel IsolationLevel { get; set; }

    /// <summary>Gets or sets whether the background outbox delivery hosted service is disabled.</summary>
    bool DisableDeliveryService { get; set; }

    /// <summary>Gets or sets whether the background inbox/outbox cleanup hosted service is disabled.</summary>
    bool DisableInboxCleanupService { get; set; }

    /// <summary>
    /// Enables the scoped Bus Outbox so scoped <c>IPublishEndpoint</c> and <c>ISendEndpointProvider</c>
    /// write into the transactional outbox instead of publishing directly to the broker.
    /// Singleton <c>IBus</c> always bypasses the Bus Outbox.
    /// </summary>
    /// <returns>This configurator for fluent chaining.</returns>
    IEntityFrameworkOutboxConfigurator UseBusOutbox();

    /// <summary>
    /// Configures the SQL Server <c>UPDLOCK, READPAST, ROWLOCK</c> outbox lock strategy.
    /// </summary>
    /// <returns>This configurator for fluent chaining.</returns>
    IEntityFrameworkOutboxConfigurator UseSqlServer();

    /// <summary>
    /// Configures the PostgreSQL <c>FOR UPDATE SKIP LOCKED</c> outbox lock strategy.
    /// </summary>
    /// <returns>This configurator for fluent chaining.</returns>
    IEntityFrameworkOutboxConfigurator UsePostgres();

    /// <summary>
    /// Configures the provider-agnostic EF Core LINQ polling outbox lock strategy.
    /// </summary>
    /// <returns>This configurator for fluent chaining.</returns>
    IEntityFrameworkOutboxConfigurator UseGenericPolling();

    /// <summary>
    /// Configures a custom outbox lock strategy type.
    /// The specified type must implement <c>ServiceBroker.Net.EntityFrameworkCore.Locking.IOutboxLockStrategy</c>.
    /// </summary>
    /// <typeparam name="TStrategy">The custom lock strategy type.</typeparam>
    /// <returns>This configurator for fluent chaining.</returns>
    IEntityFrameworkOutboxConfigurator UseLockStrategy<TStrategy>()
        where TStrategy : class;
}
