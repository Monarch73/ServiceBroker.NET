using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages the lifecycle, capacity enforcement, ownership verification, lease renewal,
/// and 6-step zero-<c>WITH CLEANUP</c> teardown of ephemeral per-instance fan-out endpoints.
/// </summary>
internal interface ITemporaryEndpointManager
{
    /// <summary>
    /// Validates, provisions (or renews idempotently), and caches a temporary fan-out endpoint.
    /// </summary>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="clientInstanceId">The owning client instance identifier.</param>
    /// <param name="applicationName">The client application name.</param>
    /// <param name="orphanTtlSeconds">Requested disconnect TTL in seconds (clamped server-side).</param>
    /// <param name="enableNativePoisonHandling">Whether native poison handling is enabled on the primary queue.</param>
    /// <param name="enableDeadLetterQueue">Whether a paired native DLQ queue and service should be provisioned.</param>
    /// <param name="principal">Authenticated caller principal, or <see langword="null"/> when anonymous.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The validated temporary <see cref="EndpointTopologyModel"/>.</returns>
    Task<EndpointTopologyModel> RegisterAsync(
        string endpointName,
        string clientInstanceId,
        string applicationName,
        int orphanTtlSeconds,
        bool enableNativePoisonHandling,
        bool enableDeadLetterQueue,
        BrokerPrincipal? principal,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Verifies caller ownership and executes the idempotent 6-step teardown for a temporary endpoint.
    /// </summary>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="clientInstanceId">The calling client instance identifier.</param>
    /// <param name="principal">Authenticated caller principal, or <see langword="null"/> when anonymous.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A tuple indicating whether a row existed and was processed, and whether SQL drop was deferred.</returns>
    Task<(bool Unregistered, bool DeferredDrop)> UnregisterAsync(
        string endpointName,
        string clientInstanceId,
        BrokerPrincipal? principal,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Resolves an active temporary endpoint from the local cache or SQL store, verifying caller ownership.
    /// Returns <see langword="null"/> if the endpoint does not exist or is draining.
    /// </summary>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="clientInstanceId">The calling client instance identifier.</param>
    /// <param name="principal">Authenticated caller principal, or <see langword="null"/> when anonymous.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The resolved model and server-enforced orphan TTL, or <see langword="null"/> if unavailable.</returns>
    Task<(EndpointTopologyModel Endpoint, TimeSpan OrphanTtl)?> TryResolveActiveEndpointAsync(
        string endpointName,
        string clientInstanceId,
        BrokerPrincipal? principal,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Renews the lease expiration for an active connected temporary endpoint.
    /// </summary>
    /// <param name="endpointName">The logical temporary endpoint slug.</param>
    /// <param name="clientInstanceId">The owning client instance identifier.</param>
    /// <param name="principal">Authenticated caller principal, or <see langword="null"/> when anonymous.</param>
    /// <param name="orphanTtl">The server-clamped orphan TTL duration to extend from now.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if the lease was renewed; otherwise <see langword="false"/>.</returns>
    Task<bool> RenewLeaseAsync(
        string endpointName,
        string clientInstanceId,
        BrokerPrincipal? principal,
        TimeSpan orphanTtl,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Queries and reaps all expired or <c>Draining</c> temporary endpoints.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The number of temporary endpoints fully dropped and deleted during this sweep.</returns>
    Task<int> ReapExpiredAndDrainingAsync(CancellationToken cancellationToken = default);
}
