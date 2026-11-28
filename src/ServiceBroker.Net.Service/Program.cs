using ServiceBroker.Net.Service;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
IHealthChecksBuilder healthChecks = builder.Services.AddHealthChecks();

string? sqlConnection = builder.Configuration.GetConnectionString("ServiceBroker");
if (!string.IsNullOrWhiteSpace(sqlConnection))
{
    builder.Services.AddServiceBrokerService(options =>
    {
        builder.Configuration.GetSection("ServiceBroker").Bind(options);
        options.ConnectionString = sqlConnection;
    });
    healthChecks.AddServiceBrokerHealthCheck(options =>
    {
        builder.Configuration.GetSection("ServiceBroker:HealthCheck").Bind(options);
    });
}
else
{
    builder.Services.AddGrpc();
}

WebApplication app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.MapServiceBrokerHealthChecks();

if (!string.IsNullOrWhiteSpace(sqlConnection))
{
    app.MapServiceBrokerGrpc();
}

app.Run();

namespace ServiceBroker.Net.Service
{
    /// <summary>
    /// Assembly marker type for <c>ServiceBroker.Net.Service</c>.
    /// </summary>
    public sealed class ServiceAssemblyMarker;
}
