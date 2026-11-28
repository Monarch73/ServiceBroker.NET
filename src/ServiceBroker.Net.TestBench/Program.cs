using ModelContextProtocol.Server;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddHealthChecks();
builder.Services
    .AddMcpServer()
    .WithHttpTransport();

WebApplication app = builder.Build();

app.MapOpenApi();
app.MapHealthChecks("/health/live");
app.MapMcp("/mcp");

app.Run();

namespace ServiceBroker.Net.TestBench
{
    /// <summary>
    /// Assembly marker type for <c>ServiceBroker.Net.TestBench</c>.
    /// </summary>
    public sealed class TestBenchAssemblyMarker;
}
