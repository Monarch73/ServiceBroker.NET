namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Authentication and RBAC authorization options for the HTTP Management API, OpenAPI, and WebUI listener
/// (<c>ServiceBroker:Security:Management</c>).
/// </summary>
public sealed class ManagementSecurityOptions
{
    /// <summary>
    /// Gets or sets the authentication mode enforced on the Management API listener
    /// (default <see cref="ManagementAuthMode.Anonymous"/>).
    /// </summary>
    public ManagementAuthMode Mode { get; set; } = ManagementAuthMode.Anonymous;

    /// <summary>
    /// Gets or sets the role-name mappings used to evaluate hierarchical RBAC policies and payload inspection access.
    /// </summary>
    public ManagementRoleMappingOptions Roles { get; set; } = new();

    /// <summary>
    /// Gets or sets the configured SHA-256 hashed API key credentials used when <see cref="Mode"/> is <see cref="ManagementAuthMode.ApiKey"/>.
    /// </summary>
    public List<ApiKeyCredentialOptions> ApiKeys { get; set; } = [];

    /// <summary>
    /// Gets or sets the JWT bearer authentication options used when <see cref="Mode"/> is <see cref="ManagementAuthMode.JwtBearer"/>.
    /// </summary>
    public JwtBearerSecurityOptions? JwtBearer { get; set; }

    /// <summary>
    /// Gets or sets the OpenID Connect and cookie session options used when <see cref="Mode"/> is <see cref="ManagementAuthMode.OpenIdConnect"/>.
    /// </summary>
    public OpenIdConnectSecurityOptions? OpenIdConnect { get; set; }

    /// <summary>
    /// Gets or sets the trusted reverse-proxy header options used when <see cref="Mode"/> is <see cref="ManagementAuthMode.ForwardedHeaders"/>.
    /// </summary>
    public ForwardedHeadersSecurityOptions? ForwardedHeaders { get; set; }
}
