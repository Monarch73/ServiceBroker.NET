# ServiceBroker.NET (v2.0)

A production-grade `.NET 11` **Client–Server Messaging Broker** built exclusively atop **native Microsoft SQL Server Service Broker** (`QUEUE`, `SERVICE`, `CONTRACT`, `WAITFOR (RECEIVE)`, `BEGIN CONVERSATION TIMER`, and native multicast `SEND`).

## Architecture

- **`ServiceBroker.Net.Abstractions`** *(NuGet)* — Shared contracts (`IBus`, `IConsumer<T>`, `ConsumeContext<T>`, `IRequestClient<T>`, `MessageEnvelope`, URN `[MessageType]`, OpenTelemetry diagnostics/metrics, Management DTOs, exceptions). Zero SQL or gRPC dependencies.
- **`ServiceBroker.Net.Client`** *(NuGet)* — Lightweight HTTP/2 gRPC client SDK with MassTransit-inspired ergonomics, scoped DI (`AsyncServiceScope`), FIFO filters, Tier 1 immediate retries, atomic consume-and-forward (`ACK` piggybacking), delivery lease heartbeats, automatic reconnect, OpenTelemetry tracing, and health checks. **Zero SQL Server credentials or `Microsoft.Data.SqlClient` dependency.**
- **`ServiceBroker.Net.Service`** *(Non-root Linux Docker container)* — The sole runtime SQL Server Service Broker engine exposing:
  - **gRPC HTTP/2 Data Plane (`:5001`)**: pooled recycled dialogs (`PartitionKey` `XxHash32` affinity), native multicast Pub/Sub, dedicated-dialog Request/Response, credit-gated `WAITFOR (RECEIVE)`, savepoint failure isolation, native `DialogTimer` delayed redelivery, `PoisonMessageGuard`, and native DLQs.
  - **HTTP Control Plane (`:5000`, internal network)**: Unauthenticated Pipeline Monitoring & Operations WebUI (`/`), OpenAPI Management REST API (`/api/v1/...`), `/health/live`, and `/health/ready`.
- **`ServiceBroker.Net.TestBench`** *(Non-production Linux Docker container)* — E2E orchestration REST API (`/api/testbench/...`) and **Streamable HTTP MCP Server** (`/mcp`) for AI agents with `NFR-022` test-database safety guards.
- **`ServiceBroker.Net.Tests`** — Unified MSTest 4.x suite segmented by `[TestCategory("Unit")]`, `[TestCategory("Integration")]`, `[TestCategory("E2E")]`, and `[TestCategory("Performance")]`.

## Client Quickstart

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("http://servicebroker-service:5001");
        opt.ApplicationName = "orders-worker";
    });

    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConcurrencyLimit = 8;
        ep.ConfigureConsumer<OrderSubmittedConsumer>();
        ep.UseImmediateRetry(r => r.Exponential(3, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(2)));
        ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1)));
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();
```

## Running Container Stacks

### Production / External SQL Server (Default)
```bash
SERVICEBROKER_SQL_CONNECTION="Server=my-sql,1433;Database=ServiceBroker;User Id=sb_runtime;Password=...;Encrypt=Mandatory;" \
  docker compose -f deploy/docker-compose.service.yml up -d
```

### Local Development with Optional Bundled SQL Server 2022 + TestBench (REST + MCP)
```bash
MSSQL_SA_PASSWORD="YourStrong!Passw0rd" \
  docker compose -f deploy/docker-compose.service.yml -f deploy/docker-compose.testbench.yml --profile local-sql up -d
```
- Monitoring WebUI: `http://localhost:5000/`
- Service Management OpenAPI: `http://localhost:5000/openapi/v1.json`
- Service gRPC HTTP/2: `http://localhost:5001`
- TestBench REST & Streamable HTTP MCP: `http://localhost:5100/mcp`

## Building & Testing

```bash
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Unit
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Integration
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=E2E
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Performance
```

## Documentation

- [Technical Specification Index](docs/spec/README.md) (`SPEC-00`–`SPEC-12`, `ADR-001`–`ADR-013`)
- [DBA & Operations Runbook](docs/operations-runbook.md)

## License

MIT — see [LICENSE](LICENSE).
