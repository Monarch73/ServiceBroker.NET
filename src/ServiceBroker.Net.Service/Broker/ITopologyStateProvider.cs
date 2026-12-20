using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Provides broker instance identity, immutable topology state, startup initialization,
/// and dynamic endpoint registration/resolution.
/// </summary>
public interface ITopologyStateProvider
{
    /// <summary>Gets the unique identifier for this <c>ServiceBroker.Net.Service</c> replica.</summary>
    string ServiceInstanceId { get; }

    /// <summary>Gets the current validated immutable <see cref="ITopologyModel"/>.</summary>
    ITopologyModel CurrentModel { get; }

    /// <summary>
    /// Ensures connection pool guardrails, startup topology readiness, provisioning/validation,
    /// and initial broker GUID capture have completed.
    /// </summary>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task InitializeAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Validates and registers a receive endpoint according to the configured provisioning mode.
    /// </summary>
    /// <param name="endpointName">The logical endpoint name.</param>
    /// <param name="enableNativePoisonHandling">Whether native Service Broker poison-message handling is enabled.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The registered <see cref="EndpointTopologyModel"/>.</returns>
    Task<EndpointTopologyModel> RegisterEndpointAsync(
        string endpointName,
        bool enableNativePoisonHandling = true,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Resolves a target endpoint's SQL Service Broker service URI.
    /// </summary>
    /// <param name="endpointName">The logical endpoint name.</param>
    /// <returns>The target Service Broker service URI.</returns>
    string ResolveTargetServiceUri(string endpointName);
}
