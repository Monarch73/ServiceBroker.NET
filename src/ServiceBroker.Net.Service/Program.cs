using ServiceBroker.Net.Service;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddHealthChecks();

string? sqlConnection = builder.Configuration.GetConnectionString("ServiceBroker");
if (!string.IsNullOrWhiteSpace(sqlConnection))
{
    builder.Services.AddServiceBrokerService(options =>
    {
        builder.Configuration.GetSection("ServiceBroker").Bind(options);
        options.ConnectionString = sqlConnection;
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

app.MapHealthChecks("/health/live");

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
