namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Authentication, TLS, and authorization policy options for the gRPC data-plane listener
/// (<c>ServiceBroker:Security:Grpc</c>).
/// </summary>
public sealed class GrpcSecurityOptions
{
    /// <summary>
    /// Gets or sets the authentication mode enforced on the gRPC data-plane listener (default <see cref="GrpcAuthMode.None"/>).
    /// </summary>
    public GrpcAuthMode Mode { get; set; } = GrpcAuthMode.None;

    /// <summary>
    /// Gets or sets whether TLS must be configured on the gRPC listener when <see cref="Mode"/> uses bearer credentials.
    /// </summary>
    public bool RequireTls { get; set; }

    /// <summary>
    /// Gets or sets whether a matching <see cref="EndpointAclRule.AllowConsume"/> rule implicitly permits
    /// <c>RegisterEndpoint</c> for that same endpoint (default <see langword="true"/>).
    /// </summary>
    public bool ImplicitRegisterEndpointForConsumers { get; set; } = true;

    /// <summary>
    /// Gets or sets whether a matching <see cref="EndpointAclRule.AllowConsume"/> rule implicitly permits
    /// publishing validated <c>Fault&lt;T&gt;</c> events derived from a dead-lettered delivery on that endpoint
    /// (default <see langword="true"/>). When <see langword="false"/>, explicit <see cref="EndpointAclRule.AllowPublish"/>
    /// rules are required for every emitted fault message type URN.
    /// </summary>
    public bool ImplicitFaultPublishForConsumers { get; set; } = true;

    /// <summary>
    /// Gets or sets the server TLS certificate configuration applied strictly to the gRPC listener.
    /// </summary>
    public GrpcTlsOptions? Tls { get; set; }

    /// <summary>
    /// Gets or sets the configured SHA-256 hashed API key credentials used when <see cref="Mode"/> is <see cref="GrpcAuthMode.ApiKey"/>.
    /// </summary>
    public List<ApiKeyCredentialOptions> ApiKeys { get; set; } = [];

    /// <summary>
    /// Gets or sets the JWT bearer authentication options used when <see cref="Mode"/> is <see cref="GrpcAuthMode.JwtBearer"/>.
    /// </summary>
    public JwtBearerSecurityOptions? JwtBearer { get; set; }

    /// <summary>
    /// Gets or sets the mutual TLS options used when <see cref="Mode"/> is <see cref="GrpcAuthMode.MutualTls"/>.
    /// </summary>
    public MutualTlsSecurityOptions? MutualTls { get; set; }

    /// <summary>
    /// Gets or sets the additive per-endpoint and per-message-type ACL rules evaluated when <see cref="Mode"/> is not <see cref="GrpcAuthMode.None"/>.
    /// </summary>
    public List<EndpointAclRule> Policies { get; set; } = [];
}
