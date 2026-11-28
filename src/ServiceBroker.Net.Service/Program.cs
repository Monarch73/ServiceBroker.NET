WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddHealthChecks();

WebApplication app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.MapHealthChecks("/health/live");

app.Run();

namespace ServiceBroker.Net.Service
{
    /// <summary>
    /// Assembly marker type for <c>ServiceBroker.Net.Service</c>.
    /// </summary>
    public sealed class ServiceAssemblyMarker;
}
