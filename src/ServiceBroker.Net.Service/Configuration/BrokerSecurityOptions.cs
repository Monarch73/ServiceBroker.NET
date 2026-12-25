namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Root security configuration options bound from <c>ServiceBroker:Security</c>.
/// </summary>
public sealed class BrokerSecurityOptions
{
    /// <summary>
    /// Gets or sets authentication, TLS, and per-endpoint ACL options for the gRPC data-plane listener.
    /// </summary>
    public GrpcSecurityOptions Grpc { get; set; } = new();

    /// <summary>
    /// Gets or sets authentication and RBAC authorization options for the HTTP Management API, OpenAPI, and WebUI listener.
    /// </summary>
    public ManagementSecurityOptions Management { get; set; } = new();
}
