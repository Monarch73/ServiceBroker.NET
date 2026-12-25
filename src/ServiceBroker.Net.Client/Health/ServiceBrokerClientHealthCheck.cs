using Microsoft.Extensions.Diagnostics.HealthChecks;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Client.Health;

/// <summary>
/// ASP.NET Core / Extensions <see cref="IHealthCheck"/> reporting <c>ServiceBroker.Net.Client</c>
/// gRPC broker connectivity and active consume stream liveness (<c>FR-042</c>, <c>NFR-011</c>).
/// </summary>
internal sealed class ServiceBrokerClientHealthCheck : IHealthCheck
{
    private const string ServiceAddressKey = "serviceAddress";
    private const string ApplicationNameKey = "applicationName";
    private const string EndpointCountKey = "endpointCount";
    private const string EndpointKeyPrefix = "endpoint:";
    private const string KillSwitchKeySuffix = ":killSwitch";

    private readonly ClientConfigurationSnapshot _config;
    private readonly IEndpointStreamStateProvider _stateProvider;

    public ServiceBrokerClientHealthCheck(
        ClientConfigurationSnapshot config,
        IEndpointStreamStateProvider stateProvider)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(stateProvider);

        _config = config;
        _stateProvider = stateProvider;
    }

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        string sanitizedAddress = SensitiveDataRedactor.SanitizeUri(_config.Options.ServiceAddress);
        var data = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            [ServiceAddressKey] = sanitizedAddress,
            [ApplicationNameKey] = _config.Options.ApplicationName,
            [EndpointCountKey] = _config.Endpoints.Count,
        };

        // Producer-only clients with zero receive endpoints are Healthy once configured and running
        if (_config.Endpoints.Count == 0)
        {
            return Task.FromResult(HealthCheckResult.Healthy(
                $"ServiceBroker.Net.Client producer configured for {sanitizedAddress}.",
                data));
        }

        IReadOnlyDictionary<string, EndpointStreamState> states = _stateProvider.GetEndpointStates();
        int connected = 0;
        int paused = 0;
        int reconnecting = 0;
        int stopped = 0;

        foreach (ClientEndpointRegistration endpoint in _config.Endpoints)
        {
            EndpointStreamState state = states.TryGetValue(endpoint.EndpointName, out EndpointStreamState current)
                ? current
                : EndpointStreamState.Stopped;

            data[$"{EndpointKeyPrefix}{endpoint.EndpointName}"] = state.ToString();
            switch (state)
            {
                case EndpointStreamState.Connected:
                    connected++;
                    break;
                case EndpointStreamState.Paused:
                    paused++;
                    if (_stateProvider.TryGetKillSwitchState(endpoint.EndpointName, out string? killSwitchState)
                        && !string.IsNullOrWhiteSpace(killSwitchState))
                    {
                        data[$"{EndpointKeyPrefix}{endpoint.EndpointName}{KillSwitchKeySuffix}"] = killSwitchState;
                    }

                    break;
                case EndpointStreamState.Reconnecting:
                    reconnecting++;
                    break;
                default:
                    stopped++;
                    break;
            }
        }

        int total = _config.Endpoints.Count;
        if (connected == total)
        {
            return Task.FromResult(HealthCheckResult.Healthy(
                $"All {connected} ServiceBroker.Net.Client consume stream(s) connected to {sanitizedAddress}.",
                data));
        }

        if (connected > 0 || paused > 0)
        {
            return Task.FromResult(HealthCheckResult.Degraded(
                $"ServiceBroker.Net.Client consume streams degraded for {sanitizedAddress} ({connected}/{total} connected, {paused} paused, {reconnecting} reconnecting, {stopped} stopped).",
                data: data));
        }

        string reason;
        if (reconnecting == total)
        {
            reason = $"All {reconnecting} ServiceBroker.Net.Client consume stream(s) are reconnecting to {sanitizedAddress}.";
        }
        else if (stopped == total)
        {
            reason = $"ServiceBroker.Net.Client consume streams are stopped ({stopped}/{total}) for {sanitizedAddress}.";
        }
        else
        {
            reason = $"ServiceBroker.Net.Client consume streams are unavailable ({reconnecting} reconnecting, {stopped} stopped of {total}) for {sanitizedAddress}.";
        }

        return Task.FromResult(HealthCheckResult.Unhealthy(reason, data: data));
    }
}
