using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Non-colliding named ASP.NET Core authentication scheme constants for the gRPC data-plane
/// and HTTP Management control-plane listeners.
/// </summary>
public static class BrokerSecuritySchemes
{
    /// <summary>Named authentication scheme for gRPC API key authentication (<c>"ServiceBrokerGrpcApiKey"</c>).</summary>
    public const string GrpcApiKey = "ServiceBrokerGrpcApiKey";

    /// <summary>Named authentication scheme for gRPC JWT bearer authentication (<c>"ServiceBrokerGrpcJwtBearer"</c>).</summary>
    public const string GrpcJwtBearer = "ServiceBrokerGrpcJwtBearer";

    /// <summary>Named authentication scheme for gRPC mutual TLS client certificate authentication (<c>"ServiceBrokerGrpcCertificate"</c>).</summary>
    public const string GrpcCertificate = "ServiceBrokerGrpcCertificate";

    /// <summary>Named authentication scheme for Management API key authentication (<c>"ServiceBrokerManagementApiKey"</c>).</summary>
    public const string ManagementApiKey = "ServiceBrokerManagementApiKey";

    /// <summary>Named authentication scheme for Management JWT bearer authentication (<c>"ServiceBrokerManagementJwtBearer"</c>).</summary>
    public const string ManagementJwtBearer = "ServiceBrokerManagementJwtBearer";

    /// <summary>Named authentication scheme for Management OIDC cookie sessions (<c>"ServiceBrokerManagementCookie"</c>).</summary>
    public const string ManagementCookie = "ServiceBrokerManagementCookie";

    /// <summary>Named challenge authentication scheme for Management OpenID Connect sign-in (<c>"ServiceBrokerManagementOidc"</c>).</summary>
    public const string ManagementOidc = "ServiceBrokerManagementOidc";

    /// <summary>Named authentication scheme for Management trusted reverse-proxy header authentication (<c>"ServiceBrokerManagementForwardedHeaders"</c>).</summary>
    public const string ManagementForwardedHeaders = "ServiceBrokerManagementForwardedHeaders";

    /// <summary>
    /// Resolves the active named ASP.NET Core authentication scheme for <paramref name="mode"/>,
    /// or <see langword="null"/> when <paramref name="mode"/> is <see cref="GrpcAuthMode.None"/>.
    /// </summary>
    public static string? ResolveScheme(GrpcAuthMode mode) => mode switch
    {
        GrpcAuthMode.ApiKey => GrpcApiKey,
        GrpcAuthMode.JwtBearer => GrpcJwtBearer,
        GrpcAuthMode.MutualTls => GrpcCertificate,
        _ => null,
    };

    /// <summary>
    /// Resolves the active named ASP.NET Core authentication scheme for Management <paramref name="mode"/>,
    /// or <see langword="null"/> when <paramref name="mode"/> is <see cref="ManagementAuthMode.Anonymous"/>.
    /// </summary>
    public static string? ResolveManagementScheme(ManagementAuthMode mode) => mode switch
    {
        ManagementAuthMode.ApiKey => ManagementApiKey,
        ManagementAuthMode.JwtBearer => ManagementJwtBearer,
        ManagementAuthMode.OpenIdConnect => ManagementCookie,
        ManagementAuthMode.ForwardedHeaders => ManagementForwardedHeaders,
        _ => null,
    };
}
