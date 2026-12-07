using System.Net;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.WebUi;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

// Dual independent HTTP control-plane (:5000 WebUI/REST/Health) & gRPC HTTP/2 (:5001) listeners (NFR-021, ADR-012)
int? configuredHttpPort = builder.Configuration.GetValue<int?>("ServiceBroker:HttpPort");
int? configuredGrpcPort = builder.Configuration.GetValue<int?>("ServiceBroker:GrpcPort");
string? explicitUrls = builder.Configuration["ASPNETCORE_URLS"] ?? builder.Configuration["URLS"];

int? isolatedHttpPort = null;
int? isolatedGrpcPort = null;

if (configuredHttpPort.HasValue || configuredGrpcPort.HasValue)
{
    int httpPort = configuredHttpPort ?? 5000;
    int grpcPort = configuredGrpcPort ?? 5001;
    isolatedHttpPort = httpPort;
    isolatedGrpcPort = grpcPort;
    builder.WebHost.ConfigureKestrel(kestrel =>
    {
        kestrel.Listen(IPAddress.Any, httpPort, static listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
        if (grpcPort != httpPort)
        {
            kestrel.Listen(IPAddress.Any, grpcPort, static listen => listen.Protocols = HttpProtocols.Http2);
        }
    });
}
else if (string.IsNullOrWhiteSpace(explicitUrls))
{
    isolatedHttpPort = 5000;
    isolatedGrpcPort = 5001;
    builder.WebHost.ConfigureKestrel(static kestrel =>
    {
        kestrel.Listen(IPAddress.Any, 5000, static listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
        kestrel.Listen(IPAddress.Any, 5001, static listen => listen.Protocols = HttpProtocols.Http2);
    });
}

builder.Services.AddOpenApi();
IHealthChecksBuilder healthChecks = builder.Services.AddHealthChecks();

string? sqlConnection = builder.Configuration.GetConnectionString("ServiceBroker");
if (!string.IsNullOrWhiteSpace(sqlConnection))
{
    builder.Services.AddServiceBrokerService(
        options =>
        {
            builder.Configuration.GetSection("ServiceBroker").Bind(options);
            options.ConnectionString = sqlConnection;
        },
        mgmt =>
        {
            builder.Configuration.GetSection("ServiceBroker:Management").Bind(mgmt);
        });
    healthChecks.AddServiceBrokerHealthCheck(options =>
    {
        builder.Configuration.GetSection("ServiceBroker:HealthCheck").Bind(options);
    });
}
else
{
    builder.Services.AddGrpc();
    builder.Services.AddOptions<ManagementOptions>()
        .Bind(builder.Configuration.GetSection("ServiceBroker:Management"))
        .ValidateOnStart();
    healthChecks.AddCheck(
        "servicebroker-configuration",
        static () => HealthCheckResult.Unhealthy("ConnectionStrings:ServiceBroker is not configured."),
        tags: ["ready"]);
}

WebApplication app = builder.Build();

if (isolatedHttpPort.HasValue && isolatedGrpcPort.HasValue && isolatedHttpPort.Value != isolatedGrpcPort.Value)
{
    app.UseServiceBrokerPortIsolation(isolatedHttpPort.Value, isolatedGrpcPort.Value);
}

ManagementOptions managementOptions = app.Services.GetService<IOptions<ManagementOptions>>()?.Value ?? new ManagementOptions();
if (managementOptions.EnableOpenApi || app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.MapServiceBrokerHealthChecks();

if (!string.IsNullOrWhiteSpace(sqlConnection))
{
    app.MapServiceBrokerGrpc();
    app.MapServiceBrokerManagementApi();
}

if (!string.IsNullOrWhiteSpace(sqlConnection) && managementOptions.EnableWebUi)
{
    app.MapServiceBrokerWebUi();
}

app.Run();

namespace ServiceBroker.Net.Service
{
    /// <summary>
    /// Assembly marker type for <c>ServiceBroker.Net.Service</c>.
    /// </summary>
    public sealed class ServiceAssemblyMarker;
}
