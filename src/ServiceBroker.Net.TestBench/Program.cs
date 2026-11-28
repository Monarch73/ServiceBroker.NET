using ServiceBroker.Net.TestBench.Api;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Mcp;
using ServiceBroker.Net.TestBench.Services;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<TestBenchOptions>(builder.Configuration.GetSection("TestBench"));
builder.Services.AddHttpClient("ServiceManagement");
builder.Services.AddSingleton<TestBenchSqlInspector>();
builder.Services.AddSingleton<TestBenchClientOrchestrator>();

builder.Services.AddOpenApi();
builder.Services.AddHealthChecks();
builder.Services
    .AddMcpServer()
    .WithHttpTransport()
    .WithTools<TestBenchMcpTools>();

WebApplication app = builder.Build();

app.MapOpenApi();
app.MapHealthChecks("/health/live");
app.MapTestBenchRestApi();
app.MapMcp("/mcp");

app.Run();

namespace ServiceBroker.Net.TestBench
{
    /// <summary>
    /// Assembly marker type for <c>ServiceBroker.Net.TestBench</c>.
    /// </summary>
    public sealed class TestBenchAssemblyMarker;
}
