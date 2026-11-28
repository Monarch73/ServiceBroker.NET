using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Client.Health
{
    /// <summary>
    /// ASP.NET Core / Extensions <see cref="IHealthCheck"/> reporting <c>ServiceBroker.Net.Client</c>
    /// gRPC broker connectivity and active consume stream liveness (<c>FR-042</c>, <c>NFR-011</c>).
    /// </summary>
    internal sealed class ServiceBrokerClientHealthCheck : IHealthCheck
    {
        private readonly ClientConfigurationSnapshot _config;
        private readonly ServiceBrokerClientHostedService _hostedService;

        public ServiceBrokerClientHealthCheck(
            ClientConfigurationSnapshot config,
            ServiceBrokerClientHostedService hostedService)
        {
            ArgumentNullException.ThrowIfNull(config);
            ArgumentNullException.ThrowIfNull(hostedService);

            _config = config;
            _hostedService = hostedService;
        }

        public Task<HealthCheckResult> CheckHealthAsync(
            HealthCheckContext context,
            CancellationToken cancellationToken = default)
        {
            string sanitizedAddress = SensitiveDataRedactor.SanitizeUri(_config.Options.ServiceAddress);
            var data = new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["serviceAddress"] = sanitizedAddress,
                ["applicationName"] = _config.Options.ApplicationName,
                ["endpointCount"] = _config.Endpoints.Count,
            };

            // Producer-only clients with zero receive endpoints are Healthy once configured and running
            if (_config.Endpoints.Count == 0)
            {
                return Task.FromResult(HealthCheckResult.Healthy(
                    $"ServiceBroker.Net.Client producer configured for {sanitizedAddress}.",
                    data));
            }

            IReadOnlyDictionary<string, EndpointStreamState> states = _hostedService.GetEndpointStates();
            int connected = 0;
            int reconnecting = 0;
            int stopped = 0;

            foreach (ClientEndpointRegistration endpoint in _config.Endpoints)
            {
                EndpointStreamState state = states.TryGetValue(endpoint.EndpointName, out EndpointStreamState current)
                    ? current
                    : EndpointStreamState.Stopped;

                data[$"endpoint:{endpoint.EndpointName}"] = state.ToString();
                switch (state)
                {
                    case EndpointStreamState.Connected:
                        connected++;
                        break;
                    case EndpointStreamState.Reconnecting:
                        reconnecting++;
                        break;
                    default:
                        stopped++;
                        break;
                }
            }

            if (connected == _config.Endpoints.Count)
            {
                return Task.FromResult(HealthCheckResult.Healthy(
                    $"All {connected} ServiceBroker.Net.Client consume stream(s) connected to {sanitizedAddress}.",
                    data));
            }

            if (connected > 0 && reconnecting > 0)
            {
                return Task.FromResult(HealthCheckResult.Degraded(
                    $"{reconnecting} of {_config.Endpoints.Count} ServiceBroker.Net.Client consume stream(s) are reconnecting to {sanitizedAddress}.",
                    data: data));
            }

            string reason = reconnecting > 0
                ? $"All {reconnecting} ServiceBroker.Net.Client consume stream(s) are reconnecting to {sanitizedAddress}."
                : $"ServiceBroker.Net.Client consume streams are stopped ({stopped}/{_config.Endpoints.Count}) for {sanitizedAddress}.";

            return Task.FromResult(HealthCheckResult.Unhealthy(reason, data: data));
        }
    }
}

namespace ServiceBroker.Net.Client
{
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
            string name = "servicebroker-client",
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
}
