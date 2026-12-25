using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Authentication.OpenIdConnect;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Dependency injection registration helpers for Management API authentication, hierarchical RBAC policies,
/// and startup security posture warnings.
/// </summary>
internal static class ManagementSecurityRegistrationExtensions
{
    /// <summary>
    /// Registers Management RBAC services, named auth option configurators, startup warning service,
    /// and strictly only the active Management authentication scheme(s) without setting global default schemes
    /// or fallback authorization policies.
    /// </summary>
    public static IServiceCollection AddServiceBrokerManagementSecurity(
        this IServiceCollection services,
        ManagementAuthMode mode)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton<BrokerPrincipalResolver>();
        services.TryAddSingleton<ManagementRoleEvaluator>();
        services.TryAddSingleton<TrustedProxyMatcher>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IAuthorizationHandler, ManagementRoleAuthorizationHandler>());
        services.TryAddSingleton<IAuthorizationMiddlewareResultHandler, ManagementAuthorizationMiddlewareResultHandler>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigureOptions<JwtBearerOptions>, ManagementJwtBearerOptionsConfigurator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigureOptions<CookieAuthenticationOptions>, ManagementCookieOptionsConfigurator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigureOptions<OpenIdConnectOptions>, ManagementOidcOptionsConfigurator>());
        services.AddHostedService<ManagementSecurityStartupHostedService>();

        AuthenticationBuilder authBuilder = services.AddAuthentication();
        switch (mode)
        {
            case ManagementAuthMode.ApiKey:
                authBuilder.AddScheme<ManagementApiKeyAuthenticationOptions, ManagementApiKeyAuthenticationHandler>(
                    BrokerSecuritySchemes.ManagementApiKey,
                    configureOptions: null);
                break;

            case ManagementAuthMode.JwtBearer:
                authBuilder.AddJwtBearer(BrokerSecuritySchemes.ManagementJwtBearer);
                break;

            case ManagementAuthMode.OpenIdConnect:
                authBuilder.AddCookie(BrokerSecuritySchemes.ManagementCookie);
                authBuilder.AddOpenIdConnect(BrokerSecuritySchemes.ManagementOidc, static _ => { });
                break;

            case ManagementAuthMode.ForwardedHeaders:
                authBuilder.AddScheme<ManagementForwardedHeadersAuthenticationOptions, ManagementForwardedHeadersAuthenticationHandler>(
                    BrokerSecuritySchemes.ManagementForwardedHeaders,
                    configureOptions: null);
                break;
        }

        string? activeScheme = BrokerSecuritySchemes.ResolveManagementScheme(mode);
        services.AddAuthorization(options =>
        {
            ConfigureRolePolicy(options, ManagementAuthorizationPolicies.Viewer, ManagementRoleTier.Viewer, activeScheme);
            ConfigureRolePolicy(options, ManagementAuthorizationPolicies.Operator, ManagementRoleTier.Operator, activeScheme);
            ConfigureRolePolicy(options, ManagementAuthorizationPolicies.Admin, ManagementRoleTier.Admin, activeScheme);
        });

        return services;
    }

    private static void ConfigureRolePolicy(
        AuthorizationOptions options,
        string policyName,
        ManagementRoleTier tier,
        string? activeScheme) =>
        options.AddPolicy(policyName, policy =>
        {
            policy.AddRequirements(new ManagementRoleRequirement(tier));
            if (activeScheme is not null)
            {
                policy.AddAuthenticationSchemes(activeScheme);
            }
        });
}
