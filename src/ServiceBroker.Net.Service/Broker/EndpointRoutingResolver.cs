using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Resolves per-destination <see cref="EndpointRoutingOptions"/> and clamped effective dialog pool sizes
/// from <see cref="SqlServerTransportOptions"/> (<c>FR-044</c>).
/// </summary>
public sealed class EndpointRoutingResolver
{
    private readonly SqlServerTransportOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointRoutingResolver"/> class.
    /// </summary>
    /// <param name="options">The transport options containing configured endpoint routes and dialog pool settings.</param>
    public EndpointRoutingResolver(IOptions<SqlServerTransportOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
    }

    /// <summary>
    /// Resolves any configured <see cref="EndpointRoutingOptions"/> matching a logical endpoint name or full Service Broker URI.
    /// </summary>
    /// <param name="targetServiceOrEndpoint">The logical endpoint name or Service Broker URI.</param>
    /// <returns>The matching <see cref="EndpointRoutingOptions"/>, or <see langword="null"/> if none is configured.</returns>
    public EndpointRoutingOptions? Resolve(string? targetServiceOrEndpoint)
    {
        if (string.IsNullOrWhiteSpace(targetServiceOrEndpoint) || _options.EndpointRoutes.Count == 0)
        {
            return null;
        }

        if (_options.EndpointRoutes.TryGetValue(targetServiceOrEndpoint, out EndpointRoutingOptions? exact))
        {
            return exact;
        }

        if (TopologyModel.TryExtractEndpointSlugFromServiceUri(targetServiceOrEndpoint, out string? slug)
            && _options.EndpointRoutes.TryGetValue(slug, out EndpointRoutingOptions? bySlug))
        {
            return bySlug;
        }

        return null;
    }

    /// <summary>
    /// Resolves the effective dialog pool size for <paramref name="targetServiceOrEndpoint"/>, clamping any per-route
    /// override or global <see cref="SqlServerTransportOptions.DialogPoolSize"/> to the supported bounds.
    /// </summary>
    /// <param name="targetServiceOrEndpoint">Optional target endpoint name or Service Broker URI.</param>
    /// <returns>The clamped pool size in <c>[MinDialogPoolSize, MaxDialogPoolSize]</c>.</returns>
    public int ResolveEffectivePoolSize(string? targetServiceOrEndpoint)
    {
        EndpointRoutingOptions? route = Resolve(targetServiceOrEndpoint);
        int raw = route?.DialogPoolSizeOverride ?? _options.DialogPoolSize;
        return Math.Clamp(
            raw,
            ServiceBrokerServiceDefaults.MinDialogPoolSize,
            ServiceBrokerServiceDefaults.MaxDialogPoolSize);
    }
}
