namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Specifies the authentication mode enforced on the gRPC data-plane listener.
/// </summary>
public enum GrpcAuthMode
{
    /// <summary>
    /// Disables gRPC client authentication and allows anonymous access.
    /// </summary>
    None = 0,

    /// <summary>
    /// Authenticates gRPC clients using SHA-256 hashed API keys supplied in the <c>x-sb-api-key</c> metadata header.
    /// </summary>
    ApiKey = 1,

    /// <summary>
    /// Authenticates gRPC clients using OAuth 2.0 / OIDC JWT bearer tokens in the <c>authorization</c> metadata header.
    /// </summary>
    JwtBearer = 2,

    /// <summary>
    /// Authenticates gRPC clients using mutual TLS client certificates mapped to broker principals.
    /// </summary>
    MutualTls = 3,
}
