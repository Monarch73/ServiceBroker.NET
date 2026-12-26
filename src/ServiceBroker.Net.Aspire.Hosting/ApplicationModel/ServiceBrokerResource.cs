namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// Represents a containerized <c>ServiceBroker.Net.Service</c> broker resource in a .NET Aspire application model.
/// </summary>
/// <param name="name">The resource name within the distributed application.</param>
public sealed class ServiceBrokerResource(string name)
    : ContainerResource(name), IResourceWithConnectionString, IResourceWithWaitSupport
{
    /// <summary>
    /// The endpoint name exposing the HTTP Management API, Monitoring WebUI, and readiness health checks.
    /// </summary>
    public const string HttpEndpointName = "http";

    /// <summary>
    /// The endpoint name exposing the HTTP/2 gRPC data plane.
    /// </summary>
    public const string GrpcEndpointName = "grpc";

    /// <summary>
    /// The default container port for the HTTP Management API, Monitoring WebUI, and health endpoints.
    /// </summary>
    public const int DefaultHttpPort = 5000;

    /// <summary>
    /// The default container port for the gRPC data-plane endpoint.
    /// </summary>
    public const int DefaultGrpcPort = 5001;

    /// <summary>
    /// Gets the HTTP endpoint reference for the Management API, Monitoring WebUI, and readiness probe.
    /// </summary>
    public EndpointReference HttpEndpoint => field ??= new(this, HttpEndpointName);

    /// <summary>
    /// Gets the gRPC data-plane endpoint reference consumed by client applications.
    /// </summary>
    public EndpointReference GrpcEndpoint => field ??= new(this, GrpcEndpointName);

    /// <summary>
    /// Gets the connection string expression resolving to the gRPC endpoint URL (<c>{scheme}://{host}:{port}</c>).
    /// </summary>
    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"{GrpcEndpoint.Property(EndpointProperty.Url)}");
}
