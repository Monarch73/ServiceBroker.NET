using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Configures only the named <see cref="BrokerSecuritySchemes.ManagementJwtBearer"/> scheme
/// from <see cref="BrokerSecurityOptions"/> with structured authentication audit logging and metrics.
/// </summary>
internal sealed partial class ManagementJwtBearerOptionsConfigurator(
    IOptions<BrokerSecurityOptions> securityOptions,
    ILogger<ManagementJwtBearerOptionsConfigurator> logger)
    : IConfigureNamedOptions<JwtBearerOptions>
{
    private const string AuthOutcomeSucceeded = "succeeded";
    private const string AuthOutcomeFailed = "failed";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly ILogger<ManagementJwtBearerOptionsConfigurator> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));

    public void Configure(JwtBearerOptions options) => Configure(Options.DefaultName, options);

    public void Configure(string? name, JwtBearerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (!string.Equals(name, BrokerSecuritySchemes.ManagementJwtBearer, StringComparison.Ordinal))
        {
            return;
        }

        JwtBearerSecurityOptions? jwt = _securityOptions.Value.Management.JwtBearer;
        if (jwt is null)
        {
            return;
        }

        JwtBearerOptionsHelper.Apply(options, jwt, BrokerSecuritySchemes.ManagementJwtBearer);

        options.Events ??= new JwtBearerEvents();
        options.Events.OnTokenValidated = context =>
        {
            string principal = context.Principal?.Identity?.Name ?? "authenticated";
            LogAuthenticationSucceeded(
                _logger,
                principal,
                BrokerSecuritySchemes.ManagementJwtBearer,
                context.Request.Method,
                context.Request.Path.Value ?? string.Empty);
            ServiceBrokerMetrics.RecordAuthenticationAttempt(BrokerSecuritySchemes.ManagementJwtBearer, AuthOutcomeSucceeded);
            return Task.CompletedTask;
        };

        options.Events.OnAuthenticationFailed = context =>
        {
            LogAuthenticationFailed(
                _logger,
                BrokerSecuritySchemes.ManagementJwtBearer,
                context.Exception.GetType().Name,
                context.Request.Method,
                context.Request.Path.Value ?? string.Empty);
            ServiceBrokerMetrics.RecordAuthenticationAttempt(BrokerSecuritySchemes.ManagementJwtBearer, AuthOutcomeFailed);
            return Task.CompletedTask;
        };
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementAuthenticationSucceeded,
        EventName = "ManagementAuthenticationSucceeded",
        Level = LogLevel.Debug,
        Message = "Management principal '{PrincipalId}' authenticated via scheme '{Scheme}' for {Method} {Path}.")]
    private static partial void LogAuthenticationSucceeded(ILogger logger, string principalId, string scheme, string method, string path);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementAuthenticationFailed,
        EventName = "ManagementAuthenticationFailed",
        Level = LogLevel.Warning,
        Message = "Management authentication failed for scheme '{Scheme}' (reason='{Reason}') on {Method} {Path}.")]
    private static partial void LogAuthenticationFailed(ILogger logger, string scheme, string reason, string method, string path);
}
