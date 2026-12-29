# ServiceBroker.NET

[![CI](https://github.com/Monarch73/ServiceBroker.NET/actions/workflows/ci.yml/badge.svg)](https://github.com/Monarch73/ServiceBroker.NET/actions/workflows/ci.yml)
[![GHCR](https://img.shields.io/badge/GHCR-servicebroker.net-2496ED?logo=docker&logoColor=white)](https://github.com/Monarch73/ServiceBroker.NET/pkgs/container/servicebroker.net)
[![NuGet - ServiceBroker.Net.Client](https://img.shields.io/nuget/v/ServiceBroker.Net.Client?label=NuGet%20Client&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Client)
[![NuGet - ServiceBroker.Net.Abstractions](https://img.shields.io/nuget/v/ServiceBroker.Net.Abstractions?label=NuGet%20Abstractions&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Abstractions)
[![NuGet - ServiceBroker.Net.Testing](https://img.shields.io/nuget/v/ServiceBroker.Net.Testing?label=NuGet%20Testing&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Testing)
[![NuGet - ServiceBroker.Net.Sagas](https://img.shields.io/nuget/v/ServiceBroker.Net.Sagas?label=NuGet%20Sagas&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Sagas)
[![NuGet - ServiceBroker.Net.Outbox.Abstractions](https://img.shields.io/nuget/v/ServiceBroker.Net.Outbox.Abstractions?label=NuGet%20Outbox.Abstractions&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Outbox.Abstractions)
[![NuGet - ServiceBroker.Net.EntityFrameworkCore](https://img.shields.io/nuget/v/ServiceBroker.Net.EntityFrameworkCore?label=NuGet%20EntityFrameworkCore&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.EntityFrameworkCore)
[![NuGet - ServiceBroker.Net.Aspire.Hosting](https://img.shields.io/nuget/v/ServiceBroker.Net.Aspire.Hosting?label=NuGet%20Aspire.Hosting&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Aspire.Hosting)
[![.NET 10](https://img.shields.io/badge/.NET-10-512BD4)](docs/developer-guide.md#building--running-tests-from-source)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![SQL Server](https://img.shields.io/badge/SQL%20Server-2022%20%7C%202025%20%7C%20Azure%20SQL%20MI-CC2927)](#when-to-choose--when-not-to-choose)

**100% MIT-licensed `.NET 10` Client–Server message broker** built natively on **Microsoft SQL Server Service Broker**—zero separate stateful broker cluster to operate or back up.
Microservices talk exclusively over **HTTP/2 gRPC (`:5001`) with zero SQL credentials**, while `ServiceBroker.Net.Service` holds transactional `RECEIVE` locks, multicast fan-out, and `BEGIN CONVERSATION TIMER` scheduling in SQL Server.
Built for enterprise change control with **`ProvisioningMode=ValidateOnly` zero-DDL DBA scripts**, deny-by-default endpoint ACLs, OpenTelemetry export, and a built-in RBAC Operations WebUI (`:5000`).

---

## Architecture

```mermaid
flowchart LR
    Pub["Publisher / API App<br/>(ServiceBroker.Net.Client)"] -->|"gRPC HTTP/2 :5001<br/>(Zero SQL Credentials)"| Svc
    Cons["Consumer Worker App<br/>(ServiceBroker.Net.Client)"] <-->|"Bi-di gRPC Stream :5001<br/>(Credits + Explicit ACK/NACK)"| Svc

    subgraph Broker["ServiceBroker.Net.Service (Linux Container)"]
        Svc["gRPC Data Plane (:5001)<br/>+ SQL Service Broker Engine"]
        Web["Monitoring WebUI &amp; REST API (:5000)<br/>(/, /api/v1/*, /health/*)"]
    end

    Svc -->|"Sole SqlClient Owner<br/>Native QUEUE / WAITFOR RECEIVE /<br/>Multicast SEND / DialogTimer"| SQL[("Microsoft SQL Server<br/>2022 / 2025 / Azure SQL MI")]
    Ops["DevOps / Engineers"] -->|"HTTP :5000 (Anonymous / Auth + RBAC)"| Web
```

---

## Built-In Monitoring & Operations WebUI (`:5000`)

| Live Pipeline Topology & Ephemeral Fan-Out | Selective Dead-Letter Queue Inspector |
| :---: | :---: |
| ![Live pipeline topology showing durable queues, DialogTimer retry queue, shared-errors DLQ, and an ephemeral fan-out endpoint](docs/assets/webui-overview-topology.png) | ![Dead-letter queue inspector with message type, reason, origin, and UTC timestamp filters plus selective replay and purge controls](docs/assets/webui-dlq-selective.png) |
| *Real-time SVG topology for durable queues, `DialogTimer` retry queue, custom `DeadLetterEndpoint` routing, and isolated `[Ephemeral]` fan-out endpoints.* | *Filterable DLQ peek, replay, and purge with `[REDACTED]` metadata-only payloads by default (`EnablePayloadInspection=false`).* |

![Monitoring WebUI API Key authentication modal storing credentials strictly in tab sessionStorage](docs/assets/webui-rbac-auth.png)
*Built-in auth & RBAC gate supporting `ApiKey`, `JwtBearer`, `OpenIdConnect` (PKCE), and `ForwardedHeaders` with strict SHA-256 CSP and tab-scoped `sessionStorage`.*

---

## Architectural Comparison

| Capability | SQL Server Service Broker + gRPC (ServiceBroker.NET) | Dedicated AMQP Broker Clusters |
| :--- | :--- | :--- |
| **Stateful broker cluster footprint** | **None extra** — stateless `ServiceBroker.Net.Service` containers reuse your existing SQL Server instance(s) | Separate stateful 3+ node cluster requiring quorum/consensus tuning, patching, and monitoring |
| **HA / DR / backups** | Inherited directly from SQL Server Always On AG, Failover Cluster, or Azure SQL MI backups & RPO/RTO | Separate replication, backup, and DR failover runbooks independent of database state |
| **Client SQL credentials** | **Zero** — clients connect over HTTP/2 gRPC (`:5001`) with no `SqlClient` dependency or port `1433` access | No SQL credentials on clients (broker credentials/certs required per client) |
| **Per-endpoint ACLs** | Built-in deny-by-default linear-time glob ACLs (`Send`, `Publish`, `Request`, `Consume`, `Schedule*`, `Cancel`) over `ApiKey` / `JwtBearer` / `MutualTls` | Native vhost/exchange/queue permissions (varies by broker edition & auth plugin) |
| **DBA zero-DDL provisioning** | `GET /api/v1/topology/script?grantRole=sb_service_runtime` + `ProvisioningMode=ValidateOnly` | Managed via broker CLI/API definitions rather than SQL Server DBA change pipelines |
| **OpenTelemetry observability** | Opt-in OTLP (`OTEL_EXPORTER_OTLP_ENDPOINT`) with W3C `traceparent` + 56 `servicebroker.*` metrics + Grafana/Prometheus pack | Native or plugin-based Prometheus/OTel exporters depending on broker |
| **Topic, Header & Alternate Routing** | Native AMQP-style wildcard routing keys (`*` / `#`), header filters (`All` / `Any`), combined bindings with per-endpoint deduplication, and broker-configured `AlternateEndpoint` fallbacks | Native topic, headers, and alternate exchange bindings (varies by broker) |
| **Native T-SQL Bridge (`[sb].[sp_Send]` / `[sb].[sp_Publish]`)** | **Zero-polling transactional T-SQL enqueue** directly from stored procedures, triggers, ERP, and ETL jobs inside the caller's SQL transaction (`WITH EXECUTE AS OWNER`, `sb_sql_producer` `EXECUTE`-only role) | Requires an external outbox table + polling relay or separate ingestion pipeline |
| **Recurring CRON scheduling** | **Zero-polling native SQL `BEGIN CONVERSATION TIMER`** (`IRecurringMessageScheduler`, DST-safe timezones, misfire policies, idempotent multi-replica upserts, `Grpc` vs `Manual` origin isolation) | Typically requires a separate external scheduler process or polling job table |
| **Built-in RBAC WebUI** | Embedded dark-mode SPA (`:5000`) with strict CSP, redacted payloads, topology/DLQ/scheduled/recurring ops (including Create/Edit for manual schedules), & `Viewer`/`Operator`/`Admin`/`PayloadReader` RBAC | Separate management UI plugin/console; payload redaction and RBAC vary by platform |
| **Licensing** | **100% MIT License** (all 7 NuGet packages + container image) | Open-source core or commercial enterprise tiers depending on distribution |

---

## When to Choose / When Not to Choose

**Choose ServiceBroker.NET when:**
- You already operate **SQL Server 2022, 2025, or Azure SQL Managed Instance** (`EngineEdition` `2`, `3`, `4`, `8`, database `COMPATIBILITY_LEVEL >= 160`).
- You want ACID transactional messaging, **topic wildcard routing keys (`*` / `#`) & header routing (`All` / `Any`) with `AlternateEndpoint` fallbacks**, **consume-and-forward atomicity**, transactional **Outbox/Inbox**, **Sagas**, one-shot delayed delivery, and zero-polling **recurring CRON scheduling** (`IRecurringMessageScheduler`) without operating a second stateful broker cluster.
- Security and DBA governance require **zero SQL credentials on microservices**, strict gRPC ACLs, and **`ValidateOnly` zero-DDL rollouts**.

**Do NOT choose ServiceBroker.NET when:**
- You need ultra-high-throughput partitioned event-log streaming (`100k+ msg/s` with long-term replayable log retention).
- Your organization does not run SQL Server (non-SQL-Server-only shops).
- Your target database is **Azure SQL Database Single DB / Elastic Pool** (`EngineEdition = 5` lacks native Service Broker and is rejected at startup).
- You require native **AMQP / MQTT / STOMP** wire-protocol interoperability for heterogeneous third-party clients.

---

## Quickstart

### 1. Run the Broker Stack

```bash
# Option A — Full local evaluation stack (SQL Server 2022 + Broker + TestBench, non-prod only):
docker compose -f deploy/docker-compose.quickstart.yml up -d

# Option B — Connect directly to an existing SQL Server / Azure SQL MI with ENABLE_BROKER:
docker run -d \
  -e ConnectionStrings__ServiceBroker="Server=my-sql-host,1433;Database=ServiceBroker;User Id=sb_runtime;Password=YourStrongPassword!;Encrypt=Mandatory;" \
  -p 5000:5000 -p 5001:5001 \
  ghcr.io/monarch73/servicebroker.net:latest
```

Verify readiness at `http://localhost:5000/health/ready` and open the Monitoring WebUI at **`http://localhost:5000/`**.

### 2. Install NuGet Packages

```bash
dotnet add package ServiceBroker.Net.Client              # Publishers, senders, consumers & request clients
dotnet add package ServiceBroker.Net.Abstractions        # Shared message contracts (zero gRPC/SQL deps)
dotnet add package ServiceBroker.Net.Testing             # Zero-Docker in-memory ITestHarness
dotnet add package ServiceBroker.Net.Sagas               # Strongly typed state machines & sagas
dotnet add package ServiceBroker.Net.Outbox.Abstractions # Provider-agnostic outbox/inbox contracts
dotnet add package ServiceBroker.Net.EntityFrameworkCore # EF Core outbox, inbox & saga repositories
dotnet add package ServiceBroker.Net.Aspire.Hosting      # .NET Aspire AppHost orchestration (SQL + Broker + OTLP)
```

### 3. Send & Consume in ~25 Lines

```csharp
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

[MessageType("urn:message:orders:submit-order:v1")]
public sealed record SubmitOrder(string OrderId, decimal TotalAmount);

public sealed class OrderConsumer(ILogger<OrderConsumer> logger) : IConsumer<SubmitOrder>
{
    public Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken ct = default)
    {
        logger.LogInformation("Processed {OrderId} ({Total})", context.Message.OrderId, context.Message.TotalAmount);
        return Task.CompletedTask;
    }
}

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://localhost:5001"));
    cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<OrderConsumer>());
});

await using var host = builder.Build();
await host.StartAsync();

var endpoint = await host.Services.GetRequiredService<IBus>().GetSendEndpointAsync("orders");
await endpoint.SendAsync(new SubmitOrder("ORD-1001", 49.95m));
```

> **Endpoint existence:** Sends are strictly scoped to `'CURRENT DATABASE'` (unless `RemoteBrokerInstanceGuid` is configured). Target endpoints must already exist in the broker database—pre-configured on the service, pre-provisioned, or registered by a consumer at least once—otherwise `SendAsync` throws `EndpointNotFoundException` (`StatusCode.NotFound`).

See the full [Developer Guide](docs/developer-guide.md) for batch consumers, temporary fan-out endpoints, `IMessageScheduler`, `IRecurringMessageScheduler`, `Fault<T>`, lifecycle observers, `ITestHarness`, EF Core Outbox/Inbox, and Sagas.

---

## Reproducible Benchmarks (`2026-12-26`)

Durable end-to-end **SQL Server 2022** (`RTM-CU28`, `16.0.4325.4`) commits measured on **Windows 10 / Intel Core i7-8850H (12 logical cores)** — `5,000` measured messages (`500` warmup), `1,024 B` payload, `8` concurrent producers & consumers (`DialogPoolSize=32`, `MaxTotalSqlReceiveWorkers=64`):

| Scenario | Replicas | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) | Broker Memory |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **Single-Node Send** (`Batch=1`, `Conc=8`) | 1 | `354.85` | `302.77` | `765.23` | `808.98` | `84.64 MiB` |
| **Single-Node Batched Send** (`Batch=10`, `Conc=8`) | 1 | `378.24` | `5,975.47` | `10,127.52` | `10,389.02` | `79.74 MiB` |
| **Single-Node Partitioned Send** (`Batch=1`, `16 Keys`) | 1 | `527.94` | `165.32` | `270.77` | `314.68` | `81.36 MiB` |
| **Multi-Replica Send** (`Batch=1`, `Conc=8`) | 2 | `444.79` | `94.59` | `159.97` | `172.02` | `78.42 MiB` + `82.66 MiB` |

Steady-state broker memory stayed consistently at **`78–85 MiB` per replica**. Run it yourself in one command via [`benchmarks/README.md`](benchmarks/README.md) (`pwsh -File benchmarks/run-benchmarks.ps1` or `./benchmarks/run-benchmarks.sh`). Full methodology & tuning notes: **[docs/benchmarks.md](docs/benchmarks.md)**.

---

## Production DevOps & Documentation Hub

### Guides & References
- **[Configuration & Security Reference](docs/configuration-and-security-reference.md)** — Dual-port isolation (`:5000` / `:5001`), full env-var & OTLP table, Management API, selective DLQ / `DeadLetterEndpoint`, WebUI RBAC matrix, and gRPC auth/ACLs.
- **[Developer Guide](docs/developer-guide.md)** — Namespace quick reference, step-by-step publisher/consumer walkthroughs, batching, temporary endpoints, scheduling, faults, observers, testing, outbox/inbox, sagas, TestBench MCP, and building from source.
- **[DBA & Operations Runbook](docs/operations-runbook.md)** — Least-privilege SQL provisioning, Kubernetes probes, OpenTelemetry setup, and incident procedures.
- **[Migration Guide (AMQP Brokers & Enterprise .NET Stacks)](docs/migration-from-amqp-brokers.md)** — Neutral concept/API mapping table, operational differences, and incremental cutover checklist.
- **[Benchmarks](docs/benchmarks.md)** & **[Benchmark Harness](benchmarks/README.md)** — Full `2026-12-26` methodology, latency distributions, and reproduction scripts.
- **[Technical Specification (`SPEC-00`–`SPEC-12`) & ADRs (`ADR-001`–`ADR-013`)](docs/spec/README.md)** — Wire protocol, SQL mechanics, and design decisions.
- **[Security Policy](SECURITY.md)** — Supported versions, private vulnerability reporting, Cosign signature verification, and SLSA attestations.

### Deployment & Samples
- **[Kubernetes Helm Chart](deploy/helm/servicebroker/README.md)** — Dual-port services, NetworkPolicy, PDB, HPA, ServiceMonitor, and opt-in OTel configuration.
- **[Observability Pack](deploy/observability/README.md)** — OTel Collector config, 10 Prometheus alert rules, and Grafana dashboard (`servicebroker-net-overview`).
- **[.NET Aspire Sample](samples/ServiceBroker.Net.Aspire/README.md)** — End-to-end local orchestration sample with SQL Server, Broker Service, Publisher API, and Consumer Worker.

### NuGet Package READMEs
- [`ServiceBroker.Net.Abstractions`](src/ServiceBroker.Net.Abstractions/README.md) · [`ServiceBroker.Net.Client`](src/ServiceBroker.Net.Client/README.md) · [`ServiceBroker.Net.Testing`](src/ServiceBroker.Net.Testing/README.md) · [`ServiceBroker.Net.Outbox.Abstractions`](src/ServiceBroker.Net.Outbox.Abstractions/README.md) · [`ServiceBroker.Net.Sagas`](src/ServiceBroker.Net.Sagas/README.md) · [`ServiceBroker.Net.EntityFrameworkCore`](src/ServiceBroker.Net.EntityFrameworkCore/README.md) · [`ServiceBroker.Net.Aspire.Hosting`](src/ServiceBroker.Net.Aspire.Hosting/README.md)

---

## License

Released under the [MIT License](LICENSE).
