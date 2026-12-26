using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Service;

/// <summary>
/// Opt-in OpenTelemetry OTLP tracing and metrics registration for <c>ServiceBroker.Net.Service</c>.
/// </summary>
public static class ServiceBrokerOpenTelemetryExtensions
{
    private const string OtlpEndpointConfigKey = "OTEL_EXPORTER_OTLP_ENDPOINT";
    private const string ServiceNameConfigKey = "OTEL_SERVICE_NAME";
    private const string DefaultServiceName = "servicebroker-service";

    /// <summary>
    /// Registers OpenTelemetry tracing and metrics with OTLP export when <c>OTEL_EXPORTER_OTLP_ENDPOINT</c>
    /// is configured with a non-whitespace value. When unset or whitespace, no OpenTelemetry services or
    /// hosted services are registered.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configuration">The application configuration.</param>
    /// <returns>
    /// <see langword="true"/> if OTLP telemetry export was enabled and registered; otherwise <see langword="false"/>.
    /// </returns>
    public static bool AddServiceBrokerOpenTelemetry(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        string? otlpEndpoint = configuration[OtlpEndpointConfigKey];
        if (string.IsNullOrWhiteSpace(otlpEndpoint))
        {
            return false;
        }

        string? configuredServiceName = configuration[ServiceNameConfigKey];
        string serviceName = string.IsNullOrWhiteSpace(configuredServiceName)
            ? DefaultServiceName
            : configuredServiceName;

        services.AddOpenTelemetry()
            .ConfigureResource(resource => resource.AddService(serviceName))
            .WithTracing(tracing => tracing
                .AddSource(ServiceBrokerDiagnostics.ActivitySourceName)
                .AddAspNetCoreInstrumentation()
                .AddOtlpExporter())
            .WithMetrics(metrics => metrics
                .AddMeter(ServiceBrokerMetrics.MeterName)
                .AddAspNetCoreInstrumentation()
                .AddOtlpExporter());

        return true;
    }
}
