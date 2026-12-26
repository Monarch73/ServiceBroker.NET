# ServiceBroker.NET `.NET Aspire` Sample

Standalone `.NET Aspire` sample demonstrating zero-SQL-credential gRPC clients publishing and consuming events through a containerized `ServiceBroker.Net.Service` broker backed by SQL Server Service Broker.

This folder is completely isolated from the root `ServiceBroker.Net.slnx` and does not inherit the root `Directory.Build.props` or `Directory.Packages.props`.

## Architecture

- **`AppHost`** (`Microsoft.NET.Sdk` + `Aspire.Hosting.AppHost` / `Aspire.Hosting.Dotnet`): Uses **`ServiceBroker.Net.Aspire.Hosting`** (`builder.AddServiceBroker("servicebroker", sqlDb)` + `.WithReference(broker)` + `.WaitFor(broker)`) to orchestrate SQL Server (with automatic idempotent `ENABLE_BROKER` creation script), the `servicebroker` container, `publisher-api`, and `order-worker`. `publisher-api` and `order-worker` bind dynamic HTTP endpoints via `ASPNETCORE_HTTP_PORTS`.
  > In this repository, `AppHost` references `src/ServiceBroker.Net.Aspire.Hosting` via `<ProjectReference>` so live source changes are validated directly. External AppHost projects install `dotnet add package ServiceBroker.Net.Aspire.Hosting` from NuGet.org.
- **`ServiceDefaults`**: Wires OpenTelemetry logging, metrics (`ServiceBrokerMetrics.MeterName`), tracing (`ServiceBrokerDiagnostics.ActivitySourceName`), opt-in OTLP export, service discovery, standard HTTP resilience, and `/health` + `/alive` endpoints.
- **`Contracts`**: Shared `OrderSubmitted` event contract (`urn:message:aspire-demo:order-submitted:v1`) referencing `ServiceBroker.Net.Abstractions`.
- **`PublisherApi`**: Minimal API exposing `POST /orders`, validating input, and publishing `OrderSubmitted` via `IPublishEndpoint` with zero SQL credentials.
- **`OrderWorker`**: Consumes `OrderSubmitted` from receive endpoint `aspire-orders` via `IConsumer<OrderSubmitted>` and emits structured logs and OpenTelemetry spans.

## Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
- Docker Desktop or Podman (running locally)
- No `.NET Aspire` workload installation is required; `AppHost` uses the workload-free `Aspire.Hosting.AppHost` and `Aspire.Hosting.Dotnet` NuGet packages on the standard `Microsoft.NET.Sdk`.

## Run

From `samples/ServiceBroker.Net.Aspire`:

```bash
dotnet run --project AppHost
```

Aspire launches the dashboard (default URL printed in the console, typically `http://localhost:15888`), starts SQL Server, initializes the `ServiceBroker` database with `ENABLE_BROKER`, waits for the broker container readiness probe (`/health/ready`), and starts `publisher-api` and `order-worker`.

## Test `POST /orders`

Find the dynamic HTTP URL assigned to `publisher-api` in the Aspire Dashboard, then send a sample order:

### `curl`

```bash
curl -i -X POST http://localhost:<publisher-api-port>/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"ORD-1001","totalAmount":49.95}'
```

### PowerShell

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:<publisher-api-port>/orders" `
  -ContentType "application/json" `
  -Body '{"orderId":"ORD-1001","totalAmount":49.95}'
```

Expected response: `202 Accepted` with `Location: /orders/ORD-1001` and the published `OrderSubmitted` JSON payload.

## Inspecting Telemetry & Queues

- **Aspire Dashboard** (`http://localhost:15888`):
  - **Traces**: End-to-end distributed trace spanning `publisher-api` (`POST /orders` -> `publish`) and `order-worker` (`process aspire-orders`), linked via W3C `traceparent` headers inside the message envelope.
  - **Metrics**: `servicebroker.*` client counters and histograms alongside ASP.NET Core, HTTP, and .NET runtime metrics.
  - **Structured Logs**: `OrderSubmittedConsumer` log entries correlated with the active trace ID.
- **Broker WebUI** (clickable **`Monitoring WebUI`** link on `servicebroker` in the Aspire Dashboard): Assigned a dynamic host port by DCP so multiple local runs never collide. Inspect queues, active gRPC streams, subscriptions, scheduled messages, and dead-letter queues.

> **Broker-container telemetry:** Image `ghcr.io/monarch73/servicebroker.net:6.0.5` includes opt-in OpenTelemetry OTLP export (`OTEL_EXPORTER_OTLP_ENDPOINT`, wired via `.WithOtlpExporter()` in `AppHost/Program.cs`), so both client and broker-container traces and metrics appear in the Aspire Dashboard out of the box.
