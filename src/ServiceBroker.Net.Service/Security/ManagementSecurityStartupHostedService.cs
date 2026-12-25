using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Emits startup security posture warnings for anonymous Management API access outside Development
/// (<c>EventId 6101</c>) and insecure HTTPS metadata / forwarded-proto opt-outs (<c>EventId 6102</c>).
/// </summary>
internal sealed partial class ManagementSecurityStartupHostedService(
    IOptions<BrokerSecurityOptions> securityOptions,
    ILogger<ManagementSecurityStartupHostedService> logger,
    IHostEnvironment? hostEnvironment = null) : IHostedService
{
    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly ILogger<ManagementSecurityStartupHostedService> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));
    private readonly IHostEnvironment? _hostEnvironment = hostEnvironment;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (_hostEnvironment?.IsDevelopment() == true)
        {
            return Task.CompletedTask;
        }

        string environmentName = _hostEnvironment?.EnvironmentName ?? "Unknown";
        ManagementSecurityOptions management = _securityOptions.Value.Management;

        switch (management.Mode)
        {
            case ManagementAuthMode.Anonymous:
                LogAnonymousManagementAuthWarning(_logger, environmentName);
                break;

            case ManagementAuthMode.JwtBearer when management.JwtBearer is { RequireHttpsMetadata: false }:
                LogInsecureManagementAuthWarning(_logger, nameof(ManagementAuthMode.JwtBearer), "RequireHttpsMetadata=false", environmentName);
                break;

            case ManagementAuthMode.OpenIdConnect when management.OpenIdConnect is { RequireHttpsMetadata: false }:
                LogInsecureManagementAuthWarning(_logger, nameof(ManagementAuthMode.OpenIdConnect), "RequireHttpsMetadata=false", environmentName);
                break;

            case ManagementAuthMode.ForwardedHeaders when management.ForwardedHeaders is { RequireHttpsForwardedProto: false }:
                LogInsecureManagementAuthWarning(_logger, nameof(ManagementAuthMode.ForwardedHeaders), "RequireHttpsForwardedProto=false", environmentName);
                break;
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.AnonymousManagementAuthWarning,
        EventName = "AnonymousManagementAuthWarning",
        Level = LogLevel.Warning,
        Message = "Management API authentication is disabled (Mode=Anonymous) in non-Development environment '{EnvironmentName}'. Configure ApiKey, JwtBearer, OpenIdConnect, or ForwardedHeaders for production deployments.")]
    private static partial void LogAnonymousManagementAuthWarning(ILogger logger, string environmentName);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.InsecureManagementAuthWarning,
        EventName = "InsecureManagementAuthWarning",
        Level = LogLevel.Warning,
        Message = "Management authentication mode '{Mode}' has an insecure HTTPS opt-out ({Setting}) in non-Development environment '{EnvironmentName}'.")]
    private static partial void LogInsecureManagementAuthWarning(ILogger logger, string mode, string setting, string environmentName);
}
