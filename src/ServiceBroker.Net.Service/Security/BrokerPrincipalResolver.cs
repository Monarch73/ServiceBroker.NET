using System.Security.Claims;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Resolves a normalized <see cref="BrokerPrincipal"/> from an ASP.NET Core <see cref="ClaimsPrincipal"/>
/// across gRPC (<c>ApiKey</c>, <c>JwtBearer</c>, <c>MutualTls</c>) and Management
/// (<c>ApiKey</c>, <c>JwtBearer</c>, <c>OpenIdConnect</c>, <c>ForwardedHeaders</c>) authentication schemes.
/// </summary>
internal sealed class BrokerPrincipalResolver(IOptions<BrokerSecurityOptions> options)
{
    private readonly IOptions<BrokerSecurityOptions> _options = options ?? throw new ArgumentNullException(nameof(options));

    /// <summary>
    /// Converts <paramref name="claimsPrincipal"/> into a <see cref="BrokerPrincipal"/> using gRPC claim defaults,
    /// returning <see cref="BrokerPrincipal.Anonymous"/> when unauthenticated or missing a principal claim.
    /// </summary>
    public BrokerPrincipal Resolve(ClaimsPrincipal? claimsPrincipal, string? fallbackScheme = null) =>
        ResolveForGrpc(claimsPrincipal, fallbackScheme);

    /// <summary>
    /// Converts <paramref name="claimsPrincipal"/> into a <see cref="BrokerPrincipal"/> using gRPC security claim settings,
    /// returning <see cref="BrokerPrincipal.Anonymous"/> when unauthenticated or missing a principal claim.
    /// </summary>
    public BrokerPrincipal ResolveForGrpc(ClaimsPrincipal? claimsPrincipal, string? fallbackScheme = null)
    {
        JwtBearerSecurityOptions? jwtOptions = _options.Value.Grpc.JwtBearer;
        return ResolveCore(
            claimsPrincipal,
            fallbackScheme,
            jwtOptions?.PrincipalClaimTypes,
            jwtOptions?.RoleClaimType,
            jwtOptions?.ScopeClaimType,
            ServiceBrokerServiceDefaults.DefaultJwtPrincipalClaimTypes);
    }

    /// <summary>
    /// Converts <paramref name="claimsPrincipal"/> into a <see cref="BrokerPrincipal"/> using Management security
    /// claim settings (supporting both <c>JwtBearer</c> and <c>OpenIdConnect</c> claim types),
    /// returning <see cref="BrokerPrincipal.Anonymous"/> when unauthenticated or missing a principal claim.
    /// </summary>
    public BrokerPrincipal ResolveForManagement(ClaimsPrincipal? claimsPrincipal, string? fallbackScheme = null)
    {
        ManagementSecurityOptions management = _options.Value.Management;
        string effectiveScheme = ResolveEffectiveScheme(claimsPrincipal, fallbackScheme);
        bool useOidc = string.Equals(effectiveScheme, BrokerSecuritySchemes.ManagementCookie, StringComparison.Ordinal)
            || string.Equals(effectiveScheme, BrokerSecuritySchemes.ManagementOidc, StringComparison.Ordinal)
            || (management.Mode == ManagementAuthMode.OpenIdConnect
                && management.OpenIdConnect is not null
                && !string.Equals(effectiveScheme, BrokerSecuritySchemes.ManagementJwtBearer, StringComparison.Ordinal));

        if (useOidc && management.OpenIdConnect is { } oidc)
        {
            return ResolveCore(
                claimsPrincipal,
                fallbackScheme,
                oidc.PrincipalClaimTypes,
                oidc.RoleClaimType,
                oidc.ScopeClaimType,
                ServiceBrokerServiceDefaults.DefaultOidcPrincipalClaimTypes);
        }

        if (management.JwtBearer is { } jwt)
        {
            return ResolveCore(
                claimsPrincipal,
                fallbackScheme,
                jwt.PrincipalClaimTypes,
                jwt.RoleClaimType,
                jwt.ScopeClaimType,
                ServiceBrokerServiceDefaults.DefaultJwtPrincipalClaimTypes);
        }

        if (management.OpenIdConnect is { } fallbackOidc)
        {
            return ResolveCore(
                claimsPrincipal,
                fallbackScheme,
                fallbackOidc.PrincipalClaimTypes,
                fallbackOidc.RoleClaimType,
                fallbackOidc.ScopeClaimType,
                ServiceBrokerServiceDefaults.DefaultOidcPrincipalClaimTypes);
        }

        return ResolveCore(
            claimsPrincipal,
            fallbackScheme,
            principalClaimTypes: null,
            roleClaimType: null,
            scopeClaimType: null,
            ServiceBrokerServiceDefaults.DefaultJwtPrincipalClaimTypes);
    }

    private static BrokerPrincipal ResolveCore(
        ClaimsPrincipal? claimsPrincipal,
        string? fallbackScheme,
        List<string>? principalClaimTypes,
        string? roleClaimType,
        string? scopeClaimType,
        IReadOnlyList<string> defaultPrincipalClaimTypes)
    {
        if (claimsPrincipal?.Identity?.IsAuthenticated != true)
        {
            return BrokerPrincipal.Anonymous;
        }

        IReadOnlyList<string> preferredClaimTypes = principalClaimTypes?.Count > 0
            ? principalClaimTypes
            : defaultPrincipalClaimTypes;

        string? principalId = ResolvePrincipalId(claimsPrincipal, preferredClaimTypes);
        if (string.IsNullOrWhiteSpace(principalId))
        {
            return BrokerPrincipal.Anonymous;
        }

        string scheme = ResolveEffectiveScheme(claimsPrincipal, fallbackScheme);
        HashSet<string> roles = ResolveRoles(claimsPrincipal, roleClaimType, scopeClaimType);

        return new BrokerPrincipal(
            IsAuthenticated: true,
            PrincipalId: principalId,
            AuthenticationScheme: scheme,
            Roles: roles);
    }

    private static string ResolveEffectiveScheme(ClaimsPrincipal? claimsPrincipal, string? fallbackScheme) =>
        !string.IsNullOrWhiteSpace(claimsPrincipal?.Identity?.AuthenticationType)
            ? claimsPrincipal.Identity.AuthenticationType
            : fallbackScheme ?? string.Empty;

    private static string? ResolvePrincipalId(ClaimsPrincipal claimsPrincipal, IReadOnlyList<string> preferredClaimTypes)
    {
        for (int i = 0; i < preferredClaimTypes.Count; i++)
        {
            string claimType = preferredClaimTypes[i];
            if (string.IsNullOrWhiteSpace(claimType))
            {
                continue;
            }

            string? value = FindFirstNonEmptyClaimValue(claimsPrincipal, claimType);
            if (value is not null)
            {
                return value;
            }
        }

        string? nameIdentifier = FindFirstNonEmptyClaimValue(claimsPrincipal, ClaimTypes.NameIdentifier);
        if (nameIdentifier is not null)
        {
            return nameIdentifier;
        }

        string? nameClaim = FindFirstNonEmptyClaimValue(claimsPrincipal, ClaimTypes.Name);
        if (nameClaim is not null)
        {
            return nameClaim;
        }

        return !string.IsNullOrWhiteSpace(claimsPrincipal.Identity?.Name)
            ? claimsPrincipal.Identity.Name
            : null;
    }

    private static string? FindFirstNonEmptyClaimValue(ClaimsPrincipal claimsPrincipal, string claimType)
    {
        foreach (Claim claim in claimsPrincipal.Claims)
        {
            if (string.Equals(claim.Type, claimType, StringComparison.OrdinalIgnoreCase)
                && !string.IsNullOrWhiteSpace(claim.Value))
            {
                return claim.Value;
            }
        }

        return null;
    }

    private static HashSet<string> ResolveRoles(
        ClaimsPrincipal claimsPrincipal,
        string? configuredRoleClaimType,
        string? configuredScopeClaimType)
    {
        var roles = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        string roleClaimType = !string.IsNullOrWhiteSpace(configuredRoleClaimType)
            ? configuredRoleClaimType
            : ServiceBrokerServiceDefaults.DefaultJwtRoleClaimType;
        string scopeClaimType = !string.IsNullOrWhiteSpace(configuredScopeClaimType)
            ? configuredScopeClaimType
            : ServiceBrokerServiceDefaults.DefaultJwtScopeClaimType;

        foreach (Claim claim in claimsPrincipal.Claims)
        {
            if (string.IsNullOrWhiteSpace(claim.Value))
            {
                continue;
            }

            if (string.Equals(claim.Type, ClaimTypes.Role, StringComparison.OrdinalIgnoreCase)
                || string.Equals(claim.Type, roleClaimType, StringComparison.OrdinalIgnoreCase))
            {
                roles.Add(claim.Value.Trim());
            }
            else if (string.Equals(claim.Type, scopeClaimType, StringComparison.OrdinalIgnoreCase))
            {
                string[] scopes = claim.Value.Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
                foreach (string scope in scopes)
                {
                    roles.Add(scope);
                }
            }
        }

        return roles;
    }
}
