using Microsoft.Extensions.Options;
using ServiceBroker.Net.TestBench.Api;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Mcp;
using ServiceBroker.Net.TestBench.Services;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services
    .AddOptions<TestBenchOptions>()
    .Bind(builder.Configuration.GetSection("TestBench"))
    .Validate(
        o => Uri.TryCreate(o.ServiceHttpUrl, UriKind.Absolute, out _)
            && Uri.TryCreate(o.ServiceGrpcUrl, UriKind.Absolute, out _)
            && !string.IsNullOrWhiteSpace(o.SchemaName),
        "TestBenchOptions requires valid absolute ServiceHttpUrl/ServiceGrpcUrl URIs and a non-empty SchemaName.")
    .ValidateOnStart();

builder.Services.AddHttpClient("ServiceManagement", (sp, client) =>
{
    TestBenchOptions opts = sp.GetRequiredService<IOptions<TestBenchOptions>>().Value;
    client.BaseAddress = new Uri(opts.ServiceHttpUrl.TrimEnd('/') + "/");
    client.Timeout = TimeSpan.FromSeconds(30);
});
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
