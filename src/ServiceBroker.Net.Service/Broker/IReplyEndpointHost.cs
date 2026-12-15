namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages the lifecycle and runtime metadata of the per-replica Service Broker reply endpoint
/// (static pre-provisioned or dynamic auto-created queue/service) used for Request/Response correlation.
/// </summary>
public interface IReplyEndpointHost
{
    /// <summary>Gets the active SQL reply queue name once initialized, or <see langword="null"/> if not yet initialized.</summary>
    string? ReplyQueueName { get; }

    /// <summary>Gets the active SQL Service Broker reply service URI once initialized, or <see langword="null"/> if not yet initialized.</summary>
    string? ReplyServiceUri { get; }

    /// <summary>Gets whether this replica created a dynamic per-instance reply endpoint (dropped on clean shutdown).</summary>
    bool IsDynamicReplyEndpoint { get; }

    /// <summary>
    /// Ensures the reply endpoint and its background receive worker are initialized, returning the non-null <see cref="ReplyServiceUri"/>.
    /// </summary>
    /// <param name="cancellationToken">Token used to cancel initialization.</param>
    /// <returns>The initialized SQL Service Broker reply service URI.</returns>
    Task<string> EnsureInitializedAsync(CancellationToken cancellationToken = default);
}
