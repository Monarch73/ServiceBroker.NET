namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Topology persistence abstraction for provisioning and cleaning up dynamic per-instance reply endpoints
/// (<c>ADR-009</c>, <c>OQ-03</c>).
/// </summary>
public interface IDynamicReplyTopologyStore
{
    /// <summary>
    /// Autonomously creates a dynamic per-instance Service Broker reply queue and service.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The reply queue object name.</param>
    /// <param name="serviceUri">The reply Service Broker service URI.</param>
    /// <param name="contractUri">The Service Broker messaging contract URI.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task CreateDynamicReplyEndpointAsync(
        string schemaName,
        string queueName,
        string serviceUri,
        string contractUri,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Autonomously attempts best-effort cleanup of a dynamic per-instance reply service and queue on shutdown.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="queueName">The reply queue object name.</param>
    /// <param name="serviceUri">The reply Service Broker service URI.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task TryDropDynamicReplyEndpointAsync(
        string schemaName,
        string queueName,
        string serviceUri,
        CancellationToken cancellationToken = default);
}
