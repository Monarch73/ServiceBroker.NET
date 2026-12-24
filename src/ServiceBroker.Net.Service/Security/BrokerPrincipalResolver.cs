using System.Security.Claims;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Resolves a normalized <see cref="BrokerPrincipal"/> from an ASP.NET Core <see cref="ClaimsPrincipal"/>
/// across <c>ApiKey</c>, <c>JwtBearer</c>, and <c>MutualTls</c> authentication schemes.
/// </summary>
internal sealed class BrokerPrincipalResolver(IOptions<BrokerSecurityOptions> options)
{
    private readonly IOptions<BrokerSecurityOptions> _options = options ?? throw new ArgumentNullException(nameof(options));

    /// <summary>
    /// Converts <paramref name="claimsPrincipal"/> into a <see cref="BrokerPrincipal"/>,
    /// returning <see cref="BrokerPrincipal.Anonymous"/> when unauthenticated or missing a principal claim.
    /// </summary>
    public BrokerPrincipal Resolve(ClaimsPrincipal? claimsPrincipal, string? fallbackScheme = null)
    {
        if (claimsPrincipal?.Identity?.IsAuthenticated != true)
        {
            return BrokerPrincipal.Anonymous;
        }

        JwtBearerSecurityOptions? jwtOptions = _options.Value.Grpc.JwtBearer;
        string? principalId = ResolvePrincipalId(claimsPrincipal, jwtOptions);
        if (string.IsNullOrWhiteSpace(principalId))
        {
            return BrokerPrincipal.Anonymous;
        }

        string scheme = !string.IsNullOrWhiteSpace(claimsPrincipal.Identity.AuthenticationType)
            ? claimsPrincipal.Identity.AuthenticationType
            : fallbackScheme ?? string.Empty;

        HashSet<string> roles = ResolveRoles(claimsPrincipal, jwtOptions);
        return new BrokerPrincipal(
            IsAuthenticated: true,
            PrincipalId: principalId,
            AuthenticationScheme: scheme,
            Roles: roles);
    }

    private static string? ResolvePrincipalId(ClaimsPrincipal claimsPrincipal, JwtBearerSecurityOptions? jwtOptions)
    {
        IReadOnlyList<string> preferredClaimTypes = jwtOptions?.PrincipalClaimTypes.Count > 0
            ? jwtOptions.PrincipalClaimTypes
            : ServiceBrokerServiceDefaults.DefaultJwtPrincipalClaimTypes;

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

    private static HashSet<string> ResolveRoles(ClaimsPrincipal claimsPrincipal, JwtBearerSecurityOptions? jwtOptions)
    {
        var roles = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        string roleClaimType = !string.IsNullOrWhiteSpace(jwtOptions?.RoleClaimType)
            ? jwtOptions.RoleClaimType
            : ServiceBrokerServiceDefaults.DefaultJwtRoleClaimType;
        string scopeClaimType = !string.IsNullOrWhiteSpace(jwtOptions?.ScopeClaimType)
            ? jwtOptions.ScopeClaimType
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
