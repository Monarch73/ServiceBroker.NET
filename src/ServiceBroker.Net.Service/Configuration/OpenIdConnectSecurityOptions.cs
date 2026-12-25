namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Defines OpenID Connect (Authorization Code + PKCE) and cookie session options
/// for interactive Management API and Monitoring WebUI authentication.
/// </summary>
public sealed class OpenIdConnectSecurityOptions
{
    /// <summary>
    /// Gets or sets the OpenID Connect authority URI used for discovery and signing key retrieval.
    /// </summary>
    public string? Authority { get; set; }

    /// <summary>
    /// Gets or sets the registered OAuth 2.0 / OIDC client identifier.
    /// </summary>
    public string ClientId { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the optional OAuth 2.0 / OIDC client secret for confidential clients.
    /// Never logged or included in validation error messages.
    /// </summary>
    public string? ClientSecret { get; set; }

    /// <summary>
    /// Gets or sets whether HTTPS is required when fetching authority metadata and setting session cookies
    /// (default <see langword="true"/>).
    /// </summary>
    public bool RequireHttpsMetadata { get; set; } = true;

    /// <summary>
    /// Gets or sets the OIDC sign-in callback path (default <c>"/api/v1/auth/signin-oidc"</c>).
    /// </summary>
    public string CallbackPath { get; set; } = ServiceBrokerServiceDefaults.DefaultOidcCallbackPath;

    /// <summary>
    /// Gets or sets the OIDC post-logout callback path (default <c>"/api/v1/auth/signout-callback-oidc"</c>).
    /// </summary>
    public string SignedOutCallbackPath { get; set; } = ServiceBrokerServiceDefaults.DefaultOidcSignedOutCallbackPath;

    /// <summary>
    /// Gets or sets the OAuth 2.0 / OIDC scopes requested during sign-in (default <c>["openid", "profile"]</c>).
    /// </summary>
    public List<string> Scopes { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultOidcScopes];

    /// <summary>
    /// Gets or sets the ordered claim types checked to resolve the logical principal identifier
    /// (default <c>["preferred_username", "email", "name", "sub"]</c>).
    /// </summary>
    public List<string> PrincipalClaimTypes { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultOidcPrincipalClaimTypes];

    /// <summary>
    /// Gets or sets the claim type containing role assignments (default <c>"role"</c>).
    /// </summary>
    public string RoleClaimType { get; set; } = ServiceBrokerServiceDefaults.DefaultJwtRoleClaimType;

    /// <summary>
    /// Gets or sets the claim type containing space-delimited OAuth scopes treated as roles (default <c>"scope"</c>).
    /// </summary>
    public string ScopeClaimType { get; set; } = ServiceBrokerServiceDefaults.DefaultJwtScopeClaimType;

    /// <summary>
    /// Gets or sets whether additional identity claims are retrieved from the provider UserInfo endpoint
    /// (default <see langword="true"/>).
    /// </summary>
    public bool GetClaimsFromUserInfoEndpoint { get; set; } = true;

    /// <summary>
    /// Gets or sets the session cookie name (default <c>".ServiceBroker.Management"</c>).
    /// </summary>
    public string CookieName { get; set; } = ServiceBrokerServiceDefaults.DefaultManagementCookieName;

    /// <summary>
    /// Gets or sets the session cookie lifetime (default <c>08:00:00</c>).
    /// </summary>
    public TimeSpan CookieExpiration { get; set; } = ServiceBrokerServiceDefaults.DefaultManagementCookieExpiration;

    /// <summary>
    /// Gets or sets whether cookie expiration slides on active requests (default <see langword="true"/>).
    /// </summary>
    public bool SlidingExpiration { get; set; } = true;

    /// <summary>
    /// Gets or sets an optional explicit OpenID Connect discovery metadata address URI.
    /// </summary>
    public string? MetadataAddress { get; set; }
}
