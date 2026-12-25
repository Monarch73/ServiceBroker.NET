using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Configures only the named <see cref="BrokerSecuritySchemes.ManagementCookie"/> scheme with hardened
/// cookie attributes and RFC 7807 <c>401</c>/<c>403</c> JSON responses instead of HTML redirects.
/// </summary>
internal sealed class ManagementCookieOptionsConfigurator(IOptions<BrokerSecurityOptions> securityOptions)
    : IConfigureNamedOptions<CookieAuthenticationOptions>
{
    private const string UnauthorizedTitle = "Authentication required";
    private const string UnauthorizedDetail = "A valid authenticated Management session is required to access this resource.";
    private const string ForbiddenTitle = "Access denied";
    private const string ForbiddenDetail = "The caller does not have sufficient permissions to access this resource.";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));

    public void Configure(CookieAuthenticationOptions options) => Configure(Options.DefaultName, options);

    public void Configure(string? name, CookieAuthenticationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (!string.Equals(name, BrokerSecuritySchemes.ManagementCookie, StringComparison.Ordinal))
        {
            return;
        }

        OpenIdConnectSecurityOptions? oidc = _securityOptions.Value.Management.OpenIdConnect;
        if (oidc is null)
        {
            return;
        }

        options.Cookie.Name = oidc.CookieName;
        options.Cookie.HttpOnly = true;
        options.Cookie.SameSite = SameSiteMode.Strict;
        options.Cookie.Path = "/";
        options.Cookie.IsEssential = true;
        options.Cookie.SecurePolicy = oidc.RequireHttpsMetadata
            ? CookieSecurePolicy.Always
            : CookieSecurePolicy.SameAsRequest;
        options.ExpireTimeSpan = oidc.CookieExpiration;
        options.SlidingExpiration = oidc.SlidingExpiration;

        options.Events.OnRedirectToLogin = static context =>
            ManagementAuthorizationMiddlewareResultHandler.WriteProblemDetailsAsync(
                context.HttpContext,
                StatusCodes.Status401Unauthorized,
                UnauthorizedTitle,
                UnauthorizedDetail);

        options.Events.OnRedirectToAccessDenied = static context =>
            ManagementAuthorizationMiddlewareResultHandler.WriteProblemDetailsAsync(
                context.HttpContext,
                StatusCodes.Status403Forbidden,
                ForbiddenTitle,
                ForbiddenDetail);
    }
}
