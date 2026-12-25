using System.Security.Claims;
using Microsoft.AspNetCore.Authentication.OpenIdConnect;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.Protocols.OpenIdConnect;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Configures only the named <see cref="BrokerSecuritySchemes.ManagementOidc"/> scheme using
/// Authorization Code + PKCE, signing into <see cref="BrokerSecuritySchemes.ManagementCookie"/>
/// without persisting tokens or logging secrets on remote failures.
/// </summary>
internal sealed partial class ManagementOidcOptionsConfigurator(
    IOptions<BrokerSecurityOptions> securityOptions,
    ILogger<ManagementOidcOptionsConfigurator> logger)
    : IConfigureNamedOptions<OpenIdConnectOptions>
{
    private const string AuthOutcomeSucceeded = "succeeded";
    private const string AuthOutcomeFailed = "failed";
    private const string RemoteFailureRedirectPath = "/?authError=oidc_failed";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly ILogger<ManagementOidcOptionsConfigurator> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));

    public void Configure(OpenIdConnectOptions options) => Configure(Options.DefaultName, options);

    public void Configure(string? name, OpenIdConnectOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (!string.Equals(name, BrokerSecuritySchemes.ManagementOidc, StringComparison.Ordinal))
        {
            return;
        }

        OpenIdConnectSecurityOptions? oidc = _securityOptions.Value.Management.OpenIdConnect;
        if (oidc is null)
        {
            return;
        }

        options.Authority = string.IsNullOrWhiteSpace(oidc.Authority) ? null : oidc.Authority;
        if (!string.IsNullOrWhiteSpace(oidc.MetadataAddress))
        {
            options.MetadataAddress = oidc.MetadataAddress;
        }

        options.ClientId = oidc.ClientId;
        if (!string.IsNullOrWhiteSpace(oidc.ClientSecret))
        {
            options.ClientSecret = oidc.ClientSecret;
        }

        options.RequireHttpsMetadata = oidc.RequireHttpsMetadata;
        options.CallbackPath = oidc.CallbackPath;
        options.SignedOutCallbackPath = oidc.SignedOutCallbackPath;
        options.ResponseType = OpenIdConnectResponseType.Code;
        options.UsePkce = true;
        options.SignInScheme = BrokerSecuritySchemes.ManagementCookie;
        options.MapInboundClaims = false;
        options.SaveTokens = false;
        options.GetClaimsFromUserInfoEndpoint = oidc.GetClaimsFromUserInfoEndpoint;

        options.Scope.Clear();
        for (int i = 0; i < oidc.Scopes.Count; i++)
        {
            string scope = oidc.Scopes[i];
            if (!string.IsNullOrWhiteSpace(scope))
            {
                options.Scope.Add(scope.Trim());
            }
        }

        options.TokenValidationParameters.AuthenticationType = BrokerSecuritySchemes.ManagementCookie;
        options.TokenValidationParameters.RoleClaimType = !string.IsNullOrWhiteSpace(oidc.RoleClaimType)
            ? oidc.RoleClaimType
            : ServiceBrokerServiceDefaults.DefaultJwtRoleClaimType;
        options.TokenValidationParameters.NameClaimType = oidc.PrincipalClaimTypes.Count > 0
            ? oidc.PrincipalClaimTypes[0]
            : ServiceBrokerServiceDefaults.DefaultOidcPrincipalClaimTypes[0];

        options.Events.OnTicketReceived = context =>
        {
            if (context.Principal is not null)
            {
                context.Principal = NormalizeIdentityAuthenticationType(
                    context.Principal,
                    BrokerSecuritySchemes.ManagementCookie);
            }

            return Task.CompletedTask;
        };

        options.Events.OnTokenValidated = context =>
        {
            string principal = context.Principal?.Identity?.Name ?? "authenticated";
            LogAuthenticationSucceeded(
                _logger,
                principal,
                BrokerSecuritySchemes.ManagementOidc,
                context.Request.Method,
                context.Request.Path.Value ?? string.Empty);
            ServiceBrokerMetrics.RecordAuthenticationAttempt(BrokerSecuritySchemes.ManagementOidc, AuthOutcomeSucceeded);
            return Task.CompletedTask;
        };

        options.Events.OnRemoteFailure = context =>
        {
            string reason = context.Failure?.GetType().Name ?? "remote_failure";
            LogAuthenticationFailed(
                _logger,
                BrokerSecuritySchemes.ManagementOidc,
                reason,
                context.Request.Method,
                context.Request.Path.Value ?? string.Empty);
            ServiceBrokerMetrics.RecordAuthenticationAttempt(BrokerSecuritySchemes.ManagementOidc, AuthOutcomeFailed);
            context.Response.Redirect(RemoteFailureRedirectPath);
            context.HandleResponse();
            return Task.CompletedTask;
        };
    }

    private static ClaimsPrincipal NormalizeIdentityAuthenticationType(ClaimsPrincipal principal, string authenticationType)
    {
        bool needsRewrite = false;
        foreach (ClaimsIdentity identity in principal.Identities)
        {
            if (identity.IsAuthenticated
                && !string.Equals(identity.AuthenticationType, authenticationType, StringComparison.Ordinal))
            {
                needsRewrite = true;
                break;
            }
        }

        if (!needsRewrite)
        {
            return principal;
        }

        var normalizedIdentities = new List<ClaimsIdentity>();
        foreach (ClaimsIdentity identity in principal.Identities)
        {
            if (identity.IsAuthenticated
                && !string.Equals(identity.AuthenticationType, authenticationType, StringComparison.Ordinal))
            {
                normalizedIdentities.Add(new ClaimsIdentity(
                    identity.Claims,
                    authenticationType,
                    identity.NameClaimType,
                    identity.RoleClaimType));
            }
            else
            {
                normalizedIdentities.Add(identity);
            }
        }

        return new ClaimsPrincipal(normalizedIdentities);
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
