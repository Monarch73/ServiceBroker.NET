using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;

namespace ServiceBroker.Net.Client.Resilience;

/// <summary>
/// Registry owning one isolated <see cref="EndpointResiliencePipeline"/> per configured receive endpoint.
/// </summary>
internal sealed class EndpointResilienceRegistry : IDisposable
{
    private readonly Dictionary<string, EndpointResiliencePipeline> _pipelines;
    private int _disposed;

    public EndpointResilienceRegistry(
        ClientConfigurationSnapshot snapshot,
        TimeProvider timeProvider,
        ILoggerFactory loggerFactory)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(loggerFactory);

        var pipelines = new Dictionary<string, EndpointResiliencePipeline>(StringComparer.OrdinalIgnoreCase);

        try
        {
            foreach (ClientEndpointRegistration endpoint in snapshot.Endpoints)
            {
                KillSwitchCoordinator? killSwitch = endpoint.KillSwitchPolicy is { IsEnabled: true } ksPolicy
                    ? new KillSwitchCoordinator(
                        endpoint.EndpointName,
                        ksPolicy,
                        timeProvider,
                        loggerFactory.CreateLogger<KillSwitchCoordinator>(),
                        endpoint.MetricEndpointName)
                    : null;

                CircuitBreakerGate? circuitBreaker = endpoint.CircuitBreakerPolicy is { IsEnabled: true } cbPolicy
                    ? new CircuitBreakerGate(
                        endpoint.EndpointName,
                        cbPolicy,
                        timeProvider,
                        loggerFactory.CreateLogger<CircuitBreakerGate>(),
                        endpoint.MetricEndpointName)
                    : null;

                EndpointRateLimiter? rateLimiter = endpoint.RateLimitPolicy is { IsEnabled: true } rlPolicy
                    ? new EndpointRateLimiter(
                        endpoint.EndpointName,
                        rlPolicy,
                        timeProvider,
                        loggerFactory.CreateLogger<EndpointRateLimiter>(),
                        endpoint.MetricEndpointName)
                    : null;

                pipelines[endpoint.EndpointName] = new EndpointResiliencePipeline(
                    endpoint.EndpointName,
                    killSwitch,
                    circuitBreaker,
                    rateLimiter);
            }
        }
        catch
        {
            DisposePipelines(pipelines);
            throw;
        }

        _pipelines = pipelines;
    }

    /// <summary>
    /// Returns the isolated resilience pipeline for <paramref name="endpointName"/>,
    /// or <see cref="EndpointResiliencePipeline.Empty"/> if none was registered.
    /// </summary>
    public EndpointResiliencePipeline GetForEndpoint(string endpointName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return _pipelines.TryGetValue(endpointName, out EndpointResiliencePipeline? pipeline)
            ? pipeline
            : EndpointResiliencePipeline.Empty;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        DisposePipelines(_pipelines);
    }

    private static void DisposePipelines(Dictionary<string, EndpointResiliencePipeline> pipelines)
    {
        foreach (EndpointResiliencePipeline pipeline in pipelines.Values)
        {
            pipeline.KillSwitch?.Dispose();
            pipeline.RateLimiter?.Dispose();
        }
    }
}
