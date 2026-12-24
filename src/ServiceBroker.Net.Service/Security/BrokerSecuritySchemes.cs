using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Non-colliding named ASP.NET Core authentication scheme constants for the gRPC data-plane listener.
/// </summary>
public static class BrokerSecuritySchemes
{
    /// <summary>Named authentication scheme for gRPC API key authentication (<c>"ServiceBrokerGrpcApiKey"</c>).</summary>
    public const string GrpcApiKey = "ServiceBrokerGrpcApiKey";

    /// <summary>Named authentication scheme for gRPC JWT bearer authentication (<c>"ServiceBrokerGrpcJwtBearer"</c>).</summary>
    public const string GrpcJwtBearer = "ServiceBrokerGrpcJwtBearer";

    /// <summary>Named authentication scheme for gRPC mutual TLS client certificate authentication (<c>"ServiceBrokerGrpcCertificate"</c>).</summary>
    public const string GrpcCertificate = "ServiceBrokerGrpcCertificate";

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
}
