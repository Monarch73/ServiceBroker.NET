using System.Net;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.WebUi;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

var securityOptions = new BrokerSecurityOptions();
builder.Configuration.GetSection(ServiceBrokerServiceDefaults.SecuritySectionKey).Bind(securityOptions);

// Dual independent HTTP control-plane (:5000 WebUI/REST/Health) & gRPC HTTP/2 (:5001) listeners (NFR-021, ADR-012)
int? configuredHttpPort = builder.Configuration.GetValue<int?>(ServiceBrokerServiceDefaults.HttpPortConfigKey);
int? configuredGrpcPort = builder.Configuration.GetValue<int?>(ServiceBrokerServiceDefaults.GrpcPortConfigKey);
string? explicitUrls = builder.Configuration[ServiceBrokerServiceDefaults.AspNetCoreUrlsConfigKey]
    ?? builder.Configuration[ServiceBrokerServiceDefaults.UrlsConfigKey];

int? isolatedHttpPort = null;
int? isolatedGrpcPort = null;

if (configuredHttpPort.HasValue || configuredGrpcPort.HasValue || string.IsNullOrWhiteSpace(explicitUrls))
{
    int httpPort = configuredHttpPort ?? ServiceBrokerServiceDefaults.DefaultHttpPort;
    int grpcPort = configuredGrpcPort ?? ServiceBrokerServiceDefaults.DefaultGrpcPort;

    if (securityOptions.Grpc.Mode == GrpcAuthMode.MutualTls && grpcPort == httpPort)
    {
        throw new ServiceBrokerConfigurationException(
            "MutualTls mode requires separate HTTP control-plane and gRPC data-plane ports (ServiceBroker:GrpcPort must differ from ServiceBroker:HttpPort).");
    }

    isolatedHttpPort = httpPort;
    isolatedGrpcPort = grpcPort;
    builder.WebHost.ConfigureKestrel(kestrel =>
    {
        kestrel.Listen(IPAddress.Any, httpPort, static listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
        if (grpcPort != httpPort)
        {
            kestrel.Listen(IPAddress.Any, grpcPort, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
                GrpcKestrelTlsConfigurator.Configure(listen, securityOptions.Grpc);
            });
        }
    });
}
else if (securityOptions.Grpc.Mode == GrpcAuthMode.MutualTls)
{
    throw new ServiceBrokerConfigurationException(
        "MutualTls mode requires isolated HTTP control-plane and gRPC data-plane listeners; configure distinct ServiceBroker:HttpPort and ServiceBroker:GrpcPort values instead of a single URL.");
}

builder.Services.AddOpenApi();
builder.Services.AddServiceBrokerOpenTelemetry(builder.Configuration);
IHealthChecksBuilder healthChecks = builder.Services.AddHealthChecks();

string? sqlConnection = builder.Configuration.GetConnectionString(ServiceBrokerServiceDefaults.ConnectionStringName);
if (!string.IsNullOrWhiteSpace(sqlConnection))
{
    builder.Services.AddServiceBrokerService(
        options =>
        {
            IConfigurationSection serviceBrokerSection = builder.Configuration.GetSection(ServiceBrokerServiceDefaults.ServiceBrokerSectionName);
            options.BindFrom(serviceBrokerSection);
            options.ConnectionString = sqlConnection;
        },
        mgmt =>
        {
            builder.Configuration.GetSection(ServiceBrokerServiceDefaults.ManagementSectionKey).Bind(mgmt);
        },
        security =>
        {
            builder.Configuration.GetSection(ServiceBrokerServiceDefaults.SecuritySectionKey).Bind(security);
        });
    healthChecks.AddServiceBrokerHealthCheck(options =>
    {
        builder.Configuration.GetSection(ServiceBrokerServiceDefaults.HealthCheckSectionKey).Bind(options);
    });
}
else
{
    builder.Services.AddGrpc();
    builder.Services.AddSingleton<IValidateOptions<ManagementOptions>, ManagementOptionsValidator>();
    builder.Services.AddOptions<ManagementOptions>()
        .Bind(builder.Configuration.GetSection(ServiceBrokerServiceDefaults.ManagementSectionKey))
        .ValidateOnStart();
    builder.Services.AddSingleton<IValidateOptions<BrokerSecurityOptions>, BrokerSecurityOptionsValidator>();
    builder.Services.AddOptions<BrokerSecurityOptions>()
        .Bind(builder.Configuration.GetSection(ServiceBrokerServiceDefaults.SecuritySectionKey))
        .ValidateOnStart();
    builder.Services.AddServiceBrokerManagementSecurity(securityOptions.Management.Mode);
    healthChecks.AddCheck(
        "servicebroker-configuration",
        static () => HealthCheckResult.Unhealthy("ConnectionStrings:ServiceBroker is not configured."),
        tags: [ServiceBrokerHealthCheckExtensions.ReadyTag]);
}

WebApplication app = builder.Build();

if (isolatedHttpPort.HasValue && isolatedGrpcPort.HasValue && isolatedHttpPort.Value != isolatedGrpcPort.Value)
{
    app.UseServiceBrokerPortIsolation(isolatedHttpPort.Value, isolatedGrpcPort.Value);
}

app.UseServiceBrokerManagementSecurity();

ManagementOptions managementOptions = app.Services.GetService<IOptions<ManagementOptions>>()?.Value ?? new ManagementOptions();
if (managementOptions.EnableOpenApi || app.Environment.IsDevelopment())
{
    app.MapOpenApi().RequireAuthorization(ManagementAuthorizationPolicies.Viewer);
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
