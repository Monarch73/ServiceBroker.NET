using System.Text.Json;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Persistence;

namespace ServiceBroker.Net.Service.Health;

/// <summary>
/// Health check registration and ASP.NET Core endpoint mapping extensions for <c>ServiceBroker.Net.Service</c>
/// (<c>FR-042</c>, <c>NFR-021</c>, <c>SPEC-06</c> Section 4.1).
/// </summary>
public static class ServiceBrokerHealthCheckExtensions
{
    /// <summary>The default readiness health check tag used by <c>/health/ready</c>.</summary>
    public const string ReadyTag = "ready";

    private const string DefaultHealthCheckName = "servicebroker-service";
    private const string LivenessPath = "/health/live";
    private const string ReadinessPath = "/health/ready";

    private static readonly JsonSerializerOptions HealthJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false,
    };

    /// <summary>
    /// Registers <see cref="ServiceBrokerHealthCheck"/> on the ASP.NET Core health check builder.
    /// </summary>
    public static IHealthChecksBuilder AddServiceBrokerHealthCheck(
        this IHealthChecksBuilder builder,
        Action<ServiceBrokerHealthCheckOptions>? configure = null,
        string name = DefaultHealthCheckName,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        if (configure is not null)
        {
            builder.Services.Configure(configure);
        }

        string[] effectiveTags = tags is null
            ? [ReadyTag]
            : [.. tags.Append(ReadyTag).Distinct(StringComparer.OrdinalIgnoreCase)];

        return builder.Add(new HealthCheckRegistration(
            name,
            static sp => new ServiceBrokerHealthCheck(
                sp.GetRequiredService<ITopologyStateProvider>(),
                sp.GetRequiredService<IBrokerCatalogStore>(),
                sp.GetRequiredService<IReceiveEndpointDiagnostics>(),
                sp.GetRequiredService<IHostApplicationLifetime>(),
                sp.GetService<IOptions<ServiceBrokerHealthCheckOptions>>(),
                sp.GetService<IReplyEndpointHost>()),
            failureStatus,
            effectiveTags,
            timeout));
    }

    /// <summary>
    /// Maps the standard <c>/health/live</c> (process liveness) and <c>/health/ready</c> (SQL &amp; queue readiness)
    /// HTTP endpoints (<c>FR-042</c>, <c>NFR-021</c>).
    /// </summary>
    public static IEndpointRouteBuilder MapServiceBrokerHealthChecks(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        endpoints.MapHealthChecks(LivenessPath, new HealthCheckOptions
        {
            Predicate = static _ => false,
            ResponseWriter = WriteHealthJsonResponseAsync,
        }).AllowAnonymous();

        endpoints.MapHealthChecks(ReadinessPath, new HealthCheckOptions
        {
            Predicate = static registration => registration.Tags.Contains(ReadyTag, StringComparer.OrdinalIgnoreCase),
            ResponseWriter = WriteHealthJsonResponseAsync,
        }).AllowAnonymous();

        return endpoints;
    }

    private static Task WriteHealthJsonResponseAsync(HttpContext httpContext, HealthReport report)
    {
        httpContext.Response.ContentType = SystemTextJsonMessageSerializer.DefaultContentType;

        var payload = new
        {
            status = report.Status.ToString(),
            totalDurationMs = Math.Round(report.TotalDuration.TotalMilliseconds, 2),
            checks = report.Entries.ToDictionary(
                static kvp => kvp.Key,
                static kvp => new
                {
                    status = kvp.Value.Status.ToString(),
                    description = SensitiveDataRedactor.ScrubSecrets(kvp.Value.Description),
                    durationMs = Math.Round(kvp.Value.Duration.TotalMilliseconds, 2),
                    data = kvp.Value.Data,
                },
                StringComparer.Ordinal),
        };

        return httpContext.Response.WriteAsync(
            JsonSerializer.Serialize(payload, HealthJsonOptions),
            httpContext.RequestAborted);
    }
}
