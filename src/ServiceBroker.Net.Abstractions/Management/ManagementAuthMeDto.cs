namespace ServiceBroker.Net.Management;

/// <summary>
/// Represents the current caller's authentication state, resolved management roles, effective capabilities,
/// and optional OIDC session navigation URLs returned by <c>GET /api/v1/auth/me</c>.
/// </summary>
/// <param name="IsAuthenticated">Whether the caller presented a valid authenticated management identity.</param>
/// <param name="AuthMode">The active management authentication mode name.</param>
/// <param name="Principal">The resolved logical principal identifier, or <see langword="null"/> when unauthenticated.</param>
/// <param name="AuthenticationScheme">The active authentication scheme name, or <see langword="null"/> when unauthenticated.</param>
/// <param name="Roles">The sorted list of effective roles or scopes assigned to the caller.</param>
/// <param name="Capabilities">The effective capability flags granted to the caller.</param>
/// <param name="LoginUrl">The optional login URL when interactive sign-in (such as OpenID Connect) is configured.</param>
/// <param name="LogoutUrl">The optional logout URL when interactive session sign-out is configured.</param>
public sealed record ManagementAuthMeDto(
    bool IsAuthenticated,
    string AuthMode,
    string? Principal,
    string? AuthenticationScheme,
    IReadOnlyList<string> Roles,
    ManagementCapabilitiesDto Capabilities,
    string? LoginUrl = null,
    string? LogoutUrl = null);
