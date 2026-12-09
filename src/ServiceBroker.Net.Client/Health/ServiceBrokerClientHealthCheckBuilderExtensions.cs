using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;

namespace ServiceBroker.Net.Client.Health;

/// <summary>
/// Health check registration extensions for <c>ServiceBroker.Net.Client</c> (<c>FR-042</c>, <c>SPEC-06</c> Section 3.1).
/// </summary>
public static class ServiceBrokerClientHealthCheckBuilderExtensions
{
    /// <summary>
    /// Adds an <see cref="IHealthCheck"/> reporting gRPC broker connectivity and active consume stream liveness.
    /// </summary>
    /// <param name="builder">The health checks builder.</param>
    /// <param name="name">The health check name (default <c>"servicebroker-client"</c>).</param>
    /// <param name="failureStatus">Optional status reported when unhealthy.</param>
    /// <param name="tags">Optional health check tags.</param>
    /// <param name="timeout">Optional check execution timeout.</param>
    /// <returns>The updated <see cref="IHealthChecksBuilder"/>.</returns>
    public static IHealthChecksBuilder AddServiceBrokerClientHealthCheck(
        this IHealthChecksBuilder builder,
        string name = ServiceBrokerClientDefaults.DefaultHealthCheckName,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        return builder.Add(new HealthCheckRegistration(
            name,
            sp => new ServiceBrokerClientHealthCheck(
                sp.GetRequiredService<ClientConfigurationSnapshot>(),
                sp.GetRequiredService<ServiceBrokerClientHostedService>()),
            failureStatus,
            tags,
            timeout));
    }
}
