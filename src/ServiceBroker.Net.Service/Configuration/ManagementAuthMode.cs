namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Specifies the authentication mode enforced on the HTTP Management API, OpenAPI, and WebUI control-plane listener.
/// </summary>
public enum ManagementAuthMode
{
    /// <summary>
    /// Disables Management API authentication and allows anonymous access.
    /// </summary>
    Anonymous = 0,

    /// <summary>
    /// Authenticates callers using SHA-256 hashed API keys supplied in the <c>X-Api-Key</c> HTTP header.
    /// </summary>
    ApiKey = 1,

    /// <summary>
    /// Authenticates callers using OAuth 2.0 / OIDC JWT bearer tokens supplied in the <c>Authorization</c> HTTP header.
    /// </summary>
    JwtBearer = 2,

    /// <summary>
    /// Authenticates browser users via OpenID Connect Authorization Code + PKCE backed by an encrypted cookie session.
    /// </summary>
    OpenIdConnect = 3,

    /// <summary>
    /// Authenticates callers via identity headers injected by an explicitly allowlisted reverse proxy.
    /// </summary>
    ForwardedHeaders = 4,
}
