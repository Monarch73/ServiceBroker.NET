using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Emits startup security posture warnings for anonymous gRPC access outside Development
/// (<c>EventId 6001</c>) and cleartext credential authentication (<c>EventId 6002</c>).
/// </summary>
internal sealed partial class GrpcSecurityStartupHostedService(
    IOptions<BrokerSecurityOptions> securityOptions,
    ILogger<GrpcSecurityStartupHostedService> logger,
    IHostEnvironment? hostEnvironment = null) : IHostedService
{
    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly ILogger<GrpcSecurityStartupHostedService> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));
    private readonly IHostEnvironment? _hostEnvironment = hostEnvironment;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        GrpcSecurityOptions grpc = _securityOptions.Value.Grpc;

        if (grpc.Mode == GrpcAuthMode.None && _hostEnvironment?.IsDevelopment() != true)
        {
            LogAnonymousGrpcAuthWarning(_logger, _hostEnvironment?.EnvironmentName ?? "Unknown");
        }
        else if (grpc.Mode is GrpcAuthMode.ApiKey or GrpcAuthMode.JwtBearer
            && grpc.Tls is null
            && !grpc.RequireTls)
        {
            LogInsecureGrpcCredentialsWarning(_logger, grpc.Mode.ToString());
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.AnonymousGrpcAuthWarning,
        EventName = "AnonymousGrpcAuthWarning",
        Level = LogLevel.Warning,
        Message = "gRPC data-plane authentication is disabled (Mode=None) in non-Development environment '{EnvironmentName}'. Configure ApiKey, JwtBearer, or MutualTls for production deployments.")]
    private static partial void LogAnonymousGrpcAuthWarning(ILogger logger, string environmentName);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.InsecureGrpcCredentialsWarning,
        EventName = "InsecureGrpcCredentialsWarning",
        Level = LogLevel.Warning,
        Message = "gRPC authentication mode '{Mode}' is running without TLS on the gRPC listener and RequireTls is false. Credentials may transit in cleartext.")]
    private static partial void LogInsecureGrpcCredentialsWarning(ILogger logger, string mode);
}
