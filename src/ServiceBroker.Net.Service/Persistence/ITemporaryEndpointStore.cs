using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for temporary fan-out endpoint metadata, DDL lifecycle,
/// conversation draining, and deferred-safe object dropping (<c>[sb].[TemporaryEndpoints]</c>).
/// </summary>
public interface ITemporaryEndpointStore
{
    /// <summary>
    /// Atomically inserts a new <c>Active</c> temporary endpoint row or renews an existing matching row
    /// while enforcing ownership and the <paramref name="maxTemporaryEndpoints"/> cap under an application lock.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="record">The candidate temporary endpoint record to insert or renew.</param>
    /// <param name="maxTemporaryEndpoints">Maximum combined <c>Active</c> and <c>Draining</c> rows permitted.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The atomic <see cref="TemporaryEndpointRegistrationResult"/>.</returns>
    Task<TemporaryEndpointRegistrationResult> RegisterOrRenewAsync(
        string schemaName,
        TemporaryEndpointRecord record,
        int maxTemporaryEndpoints,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Renews the lease timestamps of an active temporary endpoint matching the specified owner.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="ownerInstanceId">Expected owning client instance identifier.</param>
    /// <param name="ownerPrincipalId">Expected owning principal identifier, or <see langword="null"/> when anonymous.</param>
    /// <param name="lastHeartbeatUtc">Updated heartbeat UTC timestamp.</param>
    /// <param name="expiresAtUtc">Updated lease expiration UTC timestamp.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if an active matching row was renewed; otherwise <see langword="false"/>.</returns>
    Task<bool> TryRenewLeaseAsync(
        string schemaName,
        string endpointName,
        string ownerInstanceId,
        string? ownerPrincipalId,
        DateTimeOffset lastHeartbeatUtc,
        DateTimeOffset expiresAtUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Transitions a temporary endpoint row to <c>Draining</c> state (<c>1</c>).
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if a row was found and marked draining; otherwise <see langword="false"/>.</returns>
    Task<bool> MarkDrainingAsync(
        string schemaName,
        string endpointName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes a temporary endpoint tracking row from <c>[sb].[TemporaryEndpoints]</c>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if a row was deleted; otherwise <see langword="false"/>.</returns>
    Task<bool> DeleteAsync(
        string schemaName,
        string endpointName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads a single temporary endpoint record by name.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The matching record, or <see langword="null"/> if not found.</returns>
    Task<TemporaryEndpointRecord?> GetByNameAsync(
        string schemaName,
        string endpointName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Lists all temporary endpoint rows (<c>Active</c> and <c>Draining</c>) ordered by <c>EndpointName</c>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>All persisted temporary endpoint records.</returns>
    Task<IReadOnlyList<TemporaryEndpointRecord>> ListAsync(
        string schemaName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Lists all rows that are either in <c>Draining</c> state or whose <c>ExpiresAtUtc</c> is at or before <paramref name="nowUtc"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="nowUtc">The current UTC timestamp used for expiry comparison.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>Expired or draining temporary endpoint records eligible for reaping.</returns>
    Task<IReadOnlyList<TemporaryEndpointRecord>> ListExpiredOrDrainingAsync(
        string schemaName,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes the idempotent DDL statements required to provision a temporary endpoint's SQL queue(s) and service(s).
    /// </summary>
    /// <param name="model">The durable topology model supplying schema and contract URIs.</param>
    /// <param name="endpoint">The validated temporary endpoint topology model.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task ExecuteProvisioningStatementsAsync(
        ITopologyModel model,
        EndpointTopologyModel endpoint,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Drains queued messages in bounded non-blocking batches and closes associated conversations using
    /// standard <c>END CONVERSATION</c>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="record">The temporary endpoint record being torn down.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task DrainAndEndConversationsAsync(
        string schemaName,
        TemporaryEndpointRecord record,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads the live <c>sys.service_queues.is_poison_message_handling_enabled</c> setting for a queue,
    /// returning <see langword="null"/> if the queue does not exist.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The target queue object name.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The live setting, or <see langword="null"/> if absent.</returns>
    Task<bool?> TryGetQueuePoisonHandlingAsync(
        string schemaName,
        string queueName,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to reconcile a single queue's <c>POISON_MESSAGE_HANDLING</c> setting outside any transaction
    /// with a short lock timeout, deferring lock contention to the background reconciler.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The target queue object name.</param>
    /// <param name="expectedEnabled">Desired native poison-message handling setting.</param>
    /// <param name="onDeferredAltered">Optional callback invoked if a deferred alteration succeeds later.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The actual live setting after the attempt.</returns>
    Task<bool> TryReconcileQueuePoisonHandlingAsync(
        string schemaName,
        string queueName,
        bool expectedEnabled,
        Action<bool>? onDeferredAltered = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to drop the temporary endpoint's SQL service(s) and queue(s) under a short <c>LOCK_TIMEOUT</c>.
    /// Returns <see langword="false"/> if a lock timeout or deadlock defers the drop.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="record">The temporary endpoint record being torn down.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if objects were dropped or already absent; <see langword="false"/> if deferred.</returns>
    Task<bool> TryDropObjectsAsync(
        string schemaName,
        TemporaryEndpointRecord record,
        CancellationToken cancellationToken = default);
}
