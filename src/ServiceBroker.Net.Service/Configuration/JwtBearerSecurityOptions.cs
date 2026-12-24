namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Defines OAuth 2.0 / OIDC JWT bearer token validation options.
/// Shared across gRPC data-plane and management API authentication configurations.
/// </summary>
public sealed class JwtBearerSecurityOptions
{
    /// <summary>
    /// Gets or sets the OpenID Connect authority URI used for discovery and signing key retrieval.
    /// </summary>
    public string? Authority { get; set; }

    /// <summary>
    /// Gets or sets the expected token audience (<c>aud</c> claim).
    /// </summary>
    public string? Audience { get; set; }

    /// <summary>
    /// Gets or sets whether HTTPS is required when fetching authority metadata (default <see langword="true"/>).
    /// </summary>
    public bool RequireHttpsMetadata { get; set; } = true;

    /// <summary>
    /// Gets or sets optional explicit valid issuer (<c>iss</c> claim) values accepted during token validation.
    /// </summary>
    public List<string> ValidIssuers { get; set; } = [];

    /// <summary>
    /// Gets or sets the ordered claim types checked to resolve the logical principal identifier
    /// (default <c>["client_id", "azp", "sub"]</c>).
    /// </summary>
    public List<string> PrincipalClaimTypes { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultJwtPrincipalClaimTypes];

    /// <summary>
    /// Gets or sets the claim type containing role assignments (default <c>"role"</c>).
    /// </summary>
    public string RoleClaimType { get; set; } = ServiceBrokerServiceDefaults.DefaultJwtRoleClaimType;

    /// <summary>
    /// Gets or sets the claim type containing space-delimited OAuth scopes treated as roles (default <c>"scope"</c>).
    /// </summary>
    public string ScopeClaimType { get; set; } = ServiceBrokerServiceDefaults.DefaultJwtScopeClaimType;

    /// <summary>
    /// Gets or sets an optional explicit OpenID Connect discovery metadata address URI.
    /// </summary>
    public string? MetadataAddress { get; set; }
}
