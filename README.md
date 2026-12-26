# ServiceBroker.NET

[![NuGet - ServiceBroker.Net.Client](https://img.shields.io/nuget/v/ServiceBroker.Net.Client?label=NuGet%20Client&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Client)
[![NuGet - ServiceBroker.Net.Abstractions](https://img.shields.io/nuget/v/ServiceBroker.Net.Abstractions?label=NuGet%20Abstractions&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Abstractions)
[![NuGet - ServiceBroker.Net.Testing](https://img.shields.io/nuget/v/ServiceBroker.Net.Testing?label=NuGet%20Testing&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Testing)
[![.NET 10](https://img.shields.io/badge/.NET-10-512BD4)](#building--running-tests-from-source)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![SQL Server](https://img.shields.io/badge/SQL%20Server-2019%20%7C%202022%20%7C%202025%20%7C%20Azure%20SQL%20MI-CC2927)](#supported-sql-server-platforms)

**ServiceBroker.NET** is a `.NET 10`, **MIT-licensed Client–Server Messaging Broker** built natively on top of **Microsoft SQL Server Service Broker**—bringing modern, strongly typed `.NET` message-bus ergonomics (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `IConsumer<T>`, `IRequestClient<T>`) without introducing a separate messaging broker cluster, and without polluting microservices with SQL credentials or polling tables.

---

## Why ServiceBroker.NET? (Technical Overview)

Most teams already operate hardened, backed-up, highly available **Microsoft SQL Server** instances. SQL Server includes a battle-tested, ACID-transactional queuing engine (**Service Broker**), yet using it directly from microservices is notoriously difficult: dialog lifetimes leak into `sys.conversation_endpoints`, conversation-group locks serialize consumers, 5 consecutive rollbacks disable queues, and giving every microservice direct SQL access creates credential sprawl.

**ServiceBroker.NET solves this with a strict Client–Server architecture:**

```mermaid
flowchart LR
    Pub["Publisher / API App<br/>(ServiceBroker.Net.Client)"] -->|"gRPC HTTP/2 :5001<br/>(Zero SQL Credentials)"| Svc
    Cons["Consumer Worker App<br/>(ServiceBroker.Net.Client)"] <-->|"Bi-di gRPC Stream :5001<br/>(Credits + Explicit ACK/NACK)"| Svc

    subgraph Broker["ServiceBroker.Net.Service (Linux Container)"]
        Svc["gRPC Data Plane (:5001)<br/>+ SQL Service Broker Engine"]
        Web["Monitoring WebUI &amp; REST API (:5000)<br/>(/, /api/v1/*, /health/*)"]
    end

    Svc -->|"Sole SqlClient Owner<br/>Native QUEUE / WAITFOR RECEIVE /<br/>Multicast SEND / DialogTimer"| SQL[("Microsoft SQL Server<br/>2019 / 2022 / 2025 / Azure SQL MI")]
    Ops["DevOps / Engineers"] -->|"HTTP :5000 (Anonymous / Auth + RBAC)"| Web
```

### Core Technical Capabilities

- **100% Native SQL Server Service Broker (Zero Polling Tables):** Every queue, dead-letter queue (DLQ), reply queue, and delayed retry wakeup uses native `CREATE QUEUE`, `WAITFOR (RECEIVE)`, multi-handle multicast `SEND ON CONVERSATION (@h1, @h2, ...)`, and `BEGIN CONVERSATION TIMER`. Zero table-polling loops.
- **Zero SQL Credentials on Clients:** `ServiceBroker.Net.Service` is the **sole** runtime component connecting to SQL Server (`Microsoft.Data.SqlClient`). Application services using `ServiceBroker.Net.Client` communicate exclusively over HTTP/2 gRPC with zero SQL dependencies or firewall routes to port `1433`.
- **Temporary / Per-Instance Fan-Out Endpoints:** Declare ephemeral per-replica endpoints via `cfg.TemporaryEndpoint("cache-sync", ep => ...)` so horizontally scaled service instances each receive their own isolated copy of broadcast events (cache invalidation, config reload, live fan-out). Backed by SQL Schema v3 (`[sb].[TemporaryEndpoints]`), deterministic SHA-256 `tmp-{prefix}-{hash12}` slugs, server-driven lease renewal, zero-`WITH CLEANUP` graceful teardown and orphan reaping, `AllowTemporaryEndpointDdl` fail-closed protection in `ValidateOnly`/`None` modes, `MaxTemporaryEndpoints` capacity capping, cardinality-safe `"tmp:*"` OpenTelemetry metrics, and a visually separated **Ephemeral Fan-Out Endpoints** panel in the Monitoring WebUI.
- **Broker-Held Transactional `RECEIVE` & Atomic Consume-and-Forward:** `ServiceBroker.Net.Service` holds the SQL `RECEIVE` transaction open while streaming a message to a connected client. Downstream `context.SendAsync`, `context.PublishAsync`, and `context.RespondAsync` calls inside `IConsumer<T>` buffer on the client and piggyback on the gRPC `ACK` frame—committing incoming `RECEIVE` + all downstream sends in **one single ACID SQL Server transaction**. If the consumer throws, crashes, or exceeds its delivery lease, buffers discard and SQL rolls back cleanly (`0%` committed message loss).
- **High-Throughput Concurrency & Strict Partition Ordering:** Pooled recycled dialogs create independent Service Broker conversation groups for parallel consumption, while optional `PartitionKey` hashing (`XxHash32`) pins related messages (e.g., `OrderId`) to strict FIFO ordering even across multiple `Service` and `Client` replicas.
- **Broker-Durable Batch Consumers (`IConsumer<Batch<T>>`):** Process up to `MessageLimit` messages per invocation for bulk database writes, search indexing, and batched outbound calls with full broker-held SQL transaction durability, delivery lease heartbeating, pre-batch per-item poison isolation, OpenTelemetry batch span links, and zero-Docker `ITestHarness` parity. Uses strictly additive opt-in stream pipelining (`allow_pipelined_batch_delivery = 7` on `ConsumeStreamInit`) with zero SQL schema or WebUI changes (`CurrentSchemaVersion` stays `3`).
- **Native Message Scheduling & Cancellation (`IMessageScheduler`):** Schedule durable point-to-point commands and multicast events via `IMessageScheduler`, `IBus`, `ConsumeContext`, or `SendContext.ScheduledEnqueueTime`. Backed by native SQL Server `BEGIN CONVERSATION TIMER` on `[sb].[q_scheduler]` and `[sb].[ScheduledMessages]` (Schema v2)—zero table polling, survives `Service` host restarts, supports deadlock-free cancellation, atomic consume-and-schedule on `DeliveryAck`, and first-class transactional EF Core Outbox & Inbox scheduling.
- **Sagas & State Machines (`ServiceBroker.Net.Sagas`):** Strongly typed, compile-time-generic state machines (`ServiceBrokerStateMachine<TState>`) compiling down to standard `IConsumer<TMessage>` adapters with zero `Reflection.Emit`, fork-join `CompositeEvent`, parameterized `CorrelateBy`, scheduling with stale-token protection (`x-sb-saga-schedule-token`), in-memory rollback, transactional EF Core repositories (`Optimistic` and `Pessimistic` locking), and event-driven `ITestHarness` probes.
- **Four-Tier Reliability:**
  1. **Tier 1 (Client):** In-process immediate retries (`Immediate`, `Interval`, `Intervals`, `Exponential` + jitter, `Handle<T>` / `Ignore<T>`) with `0` SQL rollbacks.
  2. **Tier 2 (Service):** Durable delayed redelivery via native `BEGIN CONVERSATION TIMER` (survives Client & Service restarts and immediately releases conversation-group locks).
  3. **Tier 3 (Service):** `PoisonMessageGuard` quarantines crash/lease/doomed-tx loops at attempt `3` (strictly below SQL Server's 5-rollback queue shutdown threshold) and raises Critical `EventId 5001` + `/health/ready = 503` if SQL disables a queue (`9617`).
  4. **Tier 4 (Service):** Per-endpoint native SQL DLQ (`[sb].[q_{endpoint}_dlq]`) with fault headers, metadata-only inspection, and transactional replay/purge.
- **Client Resilience & Convention-Based Configuration:** Per-endpoint `Kill Switch` (credit-flow pause & single-probe recovery leaving backlog intact in SQL Server with zero DLQ storms and `Degraded`/`Paused` health reporting), `Circuit Breaker` (`Closed -> Open -> HalfOpen` fast-fail via `CircuitBreakerOpenException`), zero-dependency `TimeProvider`-native `Rate Limiting` (`FixedWindow`, `SlidingWindow`, `TokenBucket`), and `ConsumerDefinition<TConsumer>` discovery with deterministic precedence (`Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint(...)`).
- **Automatic `Fault<T>` Event Publishing & Lifecycle Observers:** Opt-in `Fault<TMessage>` and catch-all `Fault` events committed **atomically in the same SQL Server transaction** as terminal DLQ routing (with `urn:fault:{innerUrn}` URNs, secret scrubbing, and 5-layer fault-of-fault loop suppression), plus five exception-isolated async lifecycle observers (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`) registered via DI or dynamically connected via `IBus.Connect*Observer(...)`.
- **Built-In Monitoring WebUI, OpenAPI Management API & Observability:** Embedded SPA at `/` with strict SHA-256 script-hash CSP (default `Anonymous` internal-network mode or opt-in `ApiKey`/`JwtBearer`/`OpenIdConnect`/`ForwardedHeaders` auth with `Viewer`/`Operator`/`Admin`/`PayloadReader` RBAC; metadata-only by default—raw payloads redacted), OpenAPI REST API at `/api/v1/...`, always-anonymous `/health/live` & `/health/ready`, W3C `traceparent` OpenTelemetry tracing (`ActivitySource("ServiceBroker.Net")`), and metrics (`Meter("ServiceBroker.Net")`, including `servicebroker.faults.published` and `servicebroker.observers.errors`).
- **gRPC Client Authentication & Per-Endpoint ACLs:** Pluggable data-plane authentication (`None`, `ApiKey`, `JwtBearer`, `MutualTls`) with TLS/mTLS isolated strictly to `:5001`, deny-by-default linear-time glob ACLs (`*` / `?`, zero Regex/ReDoS), Feature #03 scheduling/cancellation ACLs (`AllowScheduleSend`, `AllowSchedulePublish`, `AllowCancelSchedule`), and atomic in-stream `DeliveryAck` downstream ACL enforcement (clean SQL rollback with zero message poisoning).
- **Wire-Safe Contracts:** Canonical UTF-8 JSON envelopes using logical URN message types (`urn:message:namespace:type:v1`)—never CLR `AssemblyQualifiedName`.

### Repository Projects

| Project | Deliverable | Purpose |
| :--- | :--- | :--- |
| `src/ServiceBroker.Net.Abstractions` | [NuGet](https://www.nuget.org/packages/ServiceBroker.Net.Abstractions) | Public interfaces, message envelopes, `[MessageType]`, OTel diagnostics, Management DTOs, exceptions. Zero SQL/gRPC dependencies. |
| `src/ServiceBroker.Net.Client` | [NuGet](https://www.nuget.org/packages/ServiceBroker.Net.Client) | HTTP/2 gRPC client SDK for publishers, senders, request clients, and consumers. Zero SQL dependencies. |
| `src/ServiceBroker.Net.Testing` | [NuGet](https://www.nuget.org/packages/ServiceBroker.Net.Testing) ([README](src/ServiceBroker.Net.Testing/README.md)) | Zero-Docker in-memory test harness (`ITestHarness`) for testing consumers, publishers, and request clients through the real `Client` pipeline. |
| `src/ServiceBroker.Net.Outbox.Abstractions` | Project / Upcoming NuGet ([README](src/ServiceBroker.Net.Outbox.Abstractions/README.md)) | Provider-agnostic transactional outbox & consumer inbox contracts, records, options, and OTel metrics (`ADR-011`). Zero EF Core/SQL/gRPC dependencies. |
| `src/ServiceBroker.Net.Sagas` | Project / Upcoming NuGet ([README](src/ServiceBroker.Net.Sagas/README.md)) | Strongly typed, compile-time-generic saga & state-machine engine with scheduling, stale-token guard, composite events, and in-memory persistence. Zero EF Core/SQL dependencies. |
| `src/ServiceBroker.Net.EntityFrameworkCore` | Project / Upcoming NuGet ([README](src/ServiceBroker.Net.EntityFrameworkCore/README.md)) | Bring-your-own-driver EF Core (`Relational` only) transactional outbox, consumer inbox, and saga repository provider for SQL Server, PostgreSQL, SQLite, and generic locking/polling. |
| `src/ServiceBroker.Net.Service` | Linux Docker Image | Production broker service (gRPC `:5001` + Monitoring WebUI / Management REST / Health `:5000`). Runs non-root. |
| `src/ServiceBroker.Net.TestBench` | Linux Docker Image *(non-prod)* | E2E orchestration REST API + **Streamable HTTP MCP server** (`/mcp`) for automated tests & AI agents. |
| `src/ServiceBroker.Net.Tests` | MSTest 4.x Host | Unified `Unit`, `Integration` (SQL 2019 & 2022), `E2E` (Docker), and `Performance` test suites. |

### Supported SQL Server Platforms

- **Supported:** SQL Server 2019, SQL Server 2022, SQL Server 2025 (Windows & Linux), and Azure SQL Managed Instance (`EngineEdition` `2`, `3`, `4`, `8`).
- **Not Supported:** Azure SQL Database Single DB / Elastic Pool (`EngineEdition = 5` lacks native Service Broker and is rejected at startup).

---

## Real Quickstart

Try the full containerized stack locally in one command using [`deploy/docker-compose.quickstart.yml`](deploy/docker-compose.quickstart.yml)—it starts **SQL Server 2022**, automatically creates the `sb_test_e2e` database with `ENABLE_BROKER`, pulls **`ghcr.io/monarch73/servicebroker.net:latest`**, and builds/starts **`ServiceBroker.Net.TestBench`**:

> **Non-Production Only (`NFR-022`):** `docker-compose.quickstart.yml` includes `ServiceBroker.Net.TestBench` and a default local SQL dev password. Never deploy it to production environments.

### 1. Start the Full Local Stack

```bash
docker compose -f deploy/docker-compose.quickstart.yml up -d
```

*(If your GHCR package visibility is still private, run `echo "$GHCR_PAT" | docker login ghcr.io -u <username> --password-stdin` first.)*

Exposed local endpoints once startup completes:

- **Broker Monitoring WebUI:** `http://localhost:5000/` (readiness probe: `http://localhost:5000/health/ready`)
- **Broker gRPC Data Plane (HTTP/2):** `http://localhost:5001`
- **TestBench REST API & OpenAPI:** `http://localhost:5100/api/testbench/overview` (`/openapi/v1.json`)
- **TestBench MCP Server (Streamable HTTP):** `http://localhost:5100/mcp`

### 2. Verify Health & Run an Interactive TestBench Round-Trip

```bash
# Confirm Broker readiness (200 OK) and TestBench overview
curl http://localhost:5000/health/ready
curl http://localhost:5100/api/testbench/overview

# Configure a dynamic consumer on endpoint "quickstart-orders"
curl -X POST http://localhost:5100/api/testbench/consumers/configure \
  -H "Content-Type: application/json" \
  -d '{"endpointName":"quickstart-orders","behavior":"succeed","concurrencyLimit":2,"subscribeToEvents":true}'

# Seed 3 messages and inspect captured deliveries
curl -X POST http://localhost:5100/api/testbench/messages/seed \
  -H "Content-Type: application/json" \
  -d '{"mode":"send-batch","endpointName":"quickstart-orders","count":3,"keyPrefix":"qs","payload":"hello-servicebroker"}'

curl http://localhost:5100/api/testbench/consumers/quickstart-orders/captured
```

### 3. Run the Automated End-to-End Tests

```bash
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=E2E
```

> `TestCategory=E2E` (`E2E01`–`E2E05`) spins up self-contained Testcontainers on random ephemeral ports and exercises SQL Server 2022, `ServiceBroker.Net.Service`, and `ServiceBroker.Net.TestBench` end to end—so it runs cleanly whether or not `docker-compose.quickstart.yml` is active.

### 4. Connect Claude CLI to the TestBench MCP Server

With the quickstart stack running, register the TestBench **Streamable HTTP MCP server** (`http://localhost:5100/mcp`) with the Claude Code CLI (`claude`):

```bash
claude mcp add --transport http servicebroker-testbench http://localhost:5100/mcp
claude mcp list
```

Then start `claude` and try prompts such as:

1. **End-to-End Flow & SQL DMV Inspection** *(exercises `configure_test_consumer`, `seed_test_messages`, `get_captured_deliveries`, `query_sql_broker_dmvs`)*:
   > Configure a succeeding test consumer on `demo-orders`, seed a batch of 5 messages to `demo-orders`, verify all 5 deliveries were captured, and inspect the SQL Service Broker DMVs to confirm there are zero pending transmission errors or leaked open dialogs.

2. **Dead-Letter Queue (DLQ) & Replay Drill** *(exercises `configure_test_consumer`, `seed_test_messages`, `peek_dlq`, `replay_dlq`, `get_captured_deliveries`)*:
   > Configure `demo-dlq` to fail always, seed 2 messages to `demo-dlq`, peek its dead-letter queue to inspect the fault metadata, switch `demo-dlq` back to succeeding, replay the DLQ, and confirm both messages arrive.

### 5. Tear Down

```bash
docker compose -f deploy/docker-compose.quickstart.yml down -v
claude mcp remove servicebroker-testbench   # optional cleanup if registered
```

---

## DevOps Quickstart: Running `ServiceBroker.Net.Service`

### Prerequisites

- Docker (with Docker Compose v2)
- An existing SQL Server 2019+ / Azure SQL Managed Instance **or** use the optional bundled SQL Server 2022 container for local evaluation.

### Option A: Connect to an External SQL Server (Production Default)

**1. Enable Service Broker once on your target database:**

```sql
CREATE DATABASE [ServiceBroker];
GO
ALTER DATABASE [ServiceBroker] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;
GO
```

**2. Pull & start the pre-built GHCR image (or build from source):**

```bash
docker pull ghcr.io/monarch73/servicebroker.net:latest
docker run -d \
  -e ConnectionStrings__ServiceBroker="Server=my-sql-host,1433;Database=ServiceBroker;User Id=sb_runtime;Password=YourStrongPassword!;Encrypt=Mandatory;" \
  -p 5000:5000 \
  -p 5001:5001 \
  ghcr.io/monarch73/servicebroker.net:latest
```

*(Prefer building locally with Docker Compose? Run `SERVICEBROKER_SQL_CONNECTION="Server=my-sql-host,1433;Database=ServiceBroker;User Id=sb_runtime;Password=YourStrongPassword!;Encrypt=Mandatory;" docker compose -f deploy/docker-compose.service.yml up -d --build`, or build directly with `docker build -f src/ServiceBroker.Net.Service/Dockerfile -t servicebroker-service:latest .`.)*

**3. Verify service health and open the Monitoring WebUI:**

```bash
curl http://localhost:5000/health/live   # 200 OK (process liveness)
curl http://localhost:5000/health/ready  # 200 OK (SQL, is_broker_enabled, queue status)
```

Open **`http://localhost:5000/`** in your browser to view the live SVG pipeline topology, queue/DLQ depths, connected gRPC clients, and management tools.

---

### Option B: Local Evaluation with Bundled SQL Server 2022 Container

**1. Start the optional local SQL Server 2022 container:**

```bash
export MSSQL_SA_PASSWORD="ServiceBroker!Dev2026"
docker compose -f deploy/docker-compose.service.yml --profile local-sql up -d --wait mssql
```

**2. Create the database with Service Broker enabled:**

```bash
docker compose -f deploy/docker-compose.service.yml exec -T mssql \
  /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C \
  -Q "IF DB_ID(N'ServiceBroker') IS NULL CREATE DATABASE [ServiceBroker]; ALTER DATABASE [ServiceBroker] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;"
```

**3. Start `ServiceBroker.Net.Service`:**

```bash
docker compose -f deploy/docker-compose.service.yml --profile local-sql up -d --build servicebroker-service
```

Check `http://localhost:5000/health/ready` and open **`http://localhost:5000/`**.

---

### Essential DevOps Configuration & Security Boundaries

`ServiceBroker.Net.Service` listens on **two independent ports** with built-in Kestrel port isolation so Kubernetes `NetworkPolicy` or firewalls can isolate them cleanly (requests for WebUI/Management/OpenAPI/Health on `:5001` return `404`, and gRPC requests on `:5000` return `404`):

| Port | Protocol | Purpose | Network Exposure |
| :---: | :--- | :--- | :--- |
| **`5000`** | HTTP/1.1 & HTTP/2 | Monitoring WebUI (`/`), Management REST API (`/api/v1/...`), OpenAPI (`/openapi/v1.json`), `/health/live`, `/health/ready` | Default `Anonymous` (internal trusted network only; `EventId 6101` warning outside `Development`) or opt-in `ServiceBroker:Security:Management` auth & RBAC |
| **`5001`** | HTTP/2 (gRPC) | Client data plane (`servicebroker.v1.BrokerService`) | Application services / cluster network |

Key environment variables for `ServiceBroker.Net.Service`:

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `ConnectionStrings__ServiceBroker` | *(required)* | SQL Server connection string (`Max Pool Size` must exceed `MaxTotalSqlReceiveWorkers + 3`, e.g. `128`; `MultipleActiveResultSets=True` is rejected at startup). |
| `ServiceBroker__ProvisioningMode` | `AutoCreate` | `AutoCreate` (dev/staging), `ValidateOnly` (recommended for production with zero-DDL SQL login), or `None`. |
| `ServiceBroker__HttpPort` / `ServiceBroker__GrpcPort` | `5000` / `5001` | Independent HTTP control-plane and gRPC HTTP/2 ports. |
| `ServiceBroker__ReplyEndpointName` | *(null)* | Static pre-provisioned reply queue slug per replica (e.g., StatefulSet pod name) for zero-DDL Request/Response. |
| `ServiceBroker__Management__ReadOnlyMode` | `false` | Set `true` to disable DLQ replay/purge, scheduled message cancellation, & subscription deletion while keeping full live monitoring active. |
| `ServiceBroker__Management__EnablePayloadInspection` | `false` | Keep `false` in production so raw message payloads stay redacted on WebUI/REST API. |
| `ServiceBroker__Management__AllowAdministrativeDialogCleanup` | `false` | Set `true` to allow administrative SQL dialog cleanup endpoints in Management API. |
| `ServiceBroker__Management__DefaultDeadLetterPeekCount` | `50` | Default number of dead-letter messages returned when `maxCount` is omitted on `GET /api/v1/endpoints/{name}/dlq`. |
| `ServiceBroker__Management__MaxDeadLetterPeekCount` | `500` | Upper bound for `maxCount` accepted by dead-letter peek operations. |
| `ServiceBroker__Management__DefaultScheduledPeekCount` | `50` | Default number of pending scheduled messages returned when `maxCount` is omitted on `GET /api/v1/scheduled`. |
| `ServiceBroker__Management__MaxScheduledPeekCount` | `500` | Upper bound for `maxCount` accepted by scheduled message listing operations. |
| `ServiceBroker__Management__MaxDeadLetterReplayCount` | `500` | Upper bound for `MaxCount` accepted by dead-letter replay operations. |
| `ServiceBroker__Management__MaxDeadLetterPurgeCount` | `5000` | Upper bound for `MaxCount` accepted by dead-letter purge operations. |
| `ServiceBroker__Management__MaxDeadLetterScanCount` | `5000` | Maximum dead-letter queue entries scanned per selective peek, replay, or purge operation. |
| `ServiceBroker__Management__MaxDeadLetterScanBytes` | `67108864` | Maximum cumulative payload bytes scanned or buffered per selective peek, replay, or purge operation (`64 MiB`). |
| `ServiceBroker__Management__MaxDialogCleanupCount` | `500` | Upper bound for `MaxDialogs` accepted by administrative dialog cleanup operations. |
| `ServiceBroker__Management__MaxTransmissionQueueErrorsCount` | `50` | Maximum number of `sys.transmission_queue` error rows returned in management overview diagnostics. |
| `ServiceBroker__AllowTemporaryEndpointDdl` | `false` | Permits dynamic DDL for temporary fan-out endpoints when `ProvisioningMode` is `ValidateOnly` or `None` (`AutoCreate` always allows it). |
| `ServiceBroker__MaxTemporaryEndpoints` | `256` | Maximum concurrent temporary endpoints (counting `Active` and `Draining` rows; valid `1..4096`). |
| `ServiceBroker__TemporaryEndpointReaperInterval` | `00:00:30` | Sweep interval for reaping expired and deferred-drop (`Draining`) temporary endpoints. |
| `ServiceBroker__MaxTemporaryEndpointTtl` | `01:00:00` | Maximum server-enforced disconnect TTL for temporary endpoints (client requests are clamped; valid `1s..24h`). |

> **Zero-DDL Production Rollouts:** Export deterministic, credential-free T-SQL + least-privilege runtime grants (`sb_service_runtime`, zero DDL permissions) via `GET http://<service>:5000/api/v1/topology/script?grantRole=sb_service_runtime`, apply it via your DBA/CI pipeline, and run `ServiceBroker.Net.Service` with `ServiceBroker__ProvisioningMode=ValidateOnly`. Schema v3 (`LibraryVersion = "2.2.0"`) includes `[sb].[ScheduledMessages]`, `[sb].[TemporaryEndpoints]`, `[sb].[q_scheduler]`, and the dedicated scheduler contract/service (`//servicebroker.net/v1/contracts/scheduler`). Temporary fan-out endpoints fail closed in `ValidateOnly`/`None` unless `AllowTemporaryEndpointDdl=true` and minimal temporary DDL grants are applied. See the [DBA & Operations Runbook](docs/operations-runbook.md) for Kubernetes probes, OpenTelemetry setup, and incident procedures.

### Management API Summary (`:5000`)

| Endpoint | Purpose |
| :--- | :--- |
| `GET /api/v1/diagnostics/overview` | Live pipeline snapshot (`PipelineOverviewDto`, including `SchedulerQueueDepth` and `PendingScheduledMessageCount`). |
| `GET /api/v1/scheduled?maxCount=50` | Lists pending scheduled messages ordered by `ScheduledEnqueueTimeUtc ASC` (payloads/headers redacted unless `EnablePayloadInspection=true`). |
| `DELETE /api/v1/scheduled/{tokenId}` | Cancels a pending scheduled message (`403` in `ReadOnlyMode`, `400` on invalid GUID, `404` if not pending/unknown). |
| `GET /api/v1/endpoints/{name}/dlq` | Peeks dead-letter queue entries for an endpoint (metadata-only by default). Supports optional query filters `messageType`, `reason`, `olderThanUtc`, `newerThanUtc`, and `originalEndpoint`, returning `scannedCount` and `hasMore`. |
| `POST /api/v1/endpoints/{name}/dlq/replay` | Replays matching dead-lettered messages atomically back to their resolved target (optional filters, `messageIds`, and `targetEndpoint` override; increments `sb-dlq-replay-count`). |
| `DELETE /api/v1/endpoints/{name}/dlq` | Purges matching dead-lettered messages atomically from the endpoint DLQ (requires `confirm: true`; supports filters, `messageIds`, and `queueEntryKeys` including corrupt/unparseable rows). |
| `GET /api/v1/subscriptions` / `DELETE /api/v1/subscriptions` | Lists or removes durable Pub/Sub subscriptions. |
| `GET /api/v1/topology/script` / `POST /api/v1/topology/validate` | Generates idempotent Schema v3 T-SQL + least-privilege grants, or validates database topology. |
| `GET /api/v1/auth/me` | Returns `ManagementAuthMeDto` (`Cache-Control: no-store`) with resolved roles, effective `ManagementCapabilitiesDto`, and optional OIDC `LoginUrl`/`LogoutUrl`. |
| `GET /api/v1/auth/login` / `POST /api/v1/auth/logout` | Initiates OIDC Authorization Code + PKCE sign-in (open-redirect guarded) or signs out the cookie session (`OpenIdConnect` mode only; logout is CSRF-protected). |
| `POST /api/v1/admin/cleanup-dialogs` | Administrative orphaned dialog cleanup (requires `Admin` role and `AllowAdministrativeDialogCleanup=true`). |

### Selective DLQ Operations & Custom Error Routing (`DeadLetterEndpoint`)

Route terminal dead-letters from one or more endpoints to a shared native DLQ service (`//prefix/services/{deadLetterEndpoint}/dlq`) while preserving `OriginalEndpoint`, with startup and topology validation rejecting missing targets, `Endpoints`/`EndpointRoutes` conflicts, self-loops, and multi-hop cycles:

```json
{
  "ServiceBroker": {
    "Transport": {
      "Endpoints": [
        {
          "EndpointName": "orders",
          "EnableNativePoisonMessageHandling": true,
          "DeadLetterEndpoint": "shared-errors"
        },
        {
          "EndpointName": "shared-errors",
          "EnableNativePoisonMessageHandling": true
        }
      ],
      "EndpointRoutes": {
        "dynamic-orders": {
          "DeadLetterEndpoint": "shared-errors"
        }
      }
    },
    "Management": {
      "MaxDeadLetterScanCount": 5000,
      "MaxDeadLetterScanBytes": 67108864
    }
  }
}
```

```bash
# Filtered peek (AND semantics across specified query parameters)
curl -G "http://localhost:5000/api/v1/endpoints/shared-errors/dlq" \
  --data-urlencode "maxCount=50" \
  --data-urlencode "messageType=urn:message:orders:submit-order:v1" \
  --data-urlencode "reason=RetryExhausted" \
  --data-urlencode "originalEndpoint=orders" \
  --data-urlencode "newerThanUtc=2026-01-01T00:00:00Z" \
  --data-urlencode "olderThanUtc=2026-12-31T23:59:59Z"

# Selective replay with optional targetEndpoint override (omit targetEndpoint to return to OriginalEndpoint)
curl -X POST "http://localhost:5000/api/v1/endpoints/shared-errors/dlq/replay" \
  -H "Content-Type: application/json" \
  -d '{
    "maxCount": 50,
    "messageType": "urn:message:orders:submit-order:v1",
    "reason": "RetryExhausted",
    "originalEndpoint": "orders",
    "targetEndpoint": "orders-retry"
  }'

# Selective purge targeting corrupt/unparseable entries via queueEntryKeys (and/or valid messageIds)
curl -X DELETE "http://localhost:5000/api/v1/endpoints/shared-errors/dlq" \
  -H "Content-Type: application/json" \
  -d '{
    "confirm": true,
    "maxCount": 100,
    "queueEntryKeys": [
      {
        "conversationHandle": "00000000-0000-0000-0000-000000000001",
        "messageSequenceNumber": 0
      }
    ]
  }'
```

### Management API Auth, WebUI & RBAC

Control-plane authentication on port `:5000` is configured under **`ServiceBroker:Security:Management`** and uses non-colliding named schemes with **zero** global `DefaultScheme` or `FallbackPolicy` (keeping `:5000`/`:5001` dual-port isolation intact). **`Mode = Anonymous` remains the default** for trusted internal networks and emits a startup `Warning` (`EventId 6101`) outside `Development`.

| Mode | Named Scheme(s) | Behavior |
| :--- | :--- | :--- |
| **`Anonymous`** *(default)* | *(none)* | Open internal-network access; `EnablePayloadInspection` applies to all callers. Emits `EventId 6101` outside `Development`. |
| **`ApiKey`** | `ServiceBrokerManagementApiKey` | Constant-time SHA-256 verification of the `X-Api-Key` header against `Management.ApiKeys`. |
| **`JwtBearer`** | `ServiceBrokerManagementJwtBearer` | Validates OAuth 2.0 / OIDC JWT signature, issuer, audience, and lifetime from `Authorization: Bearer <token>`. |
| **`OpenIdConnect`** | `ServiceBrokerManagementOidc` + `ServiceBrokerManagementCookie` | Authorization Code + PKCE browser flow with `HttpOnly`, `SameSite=Strict`, `SaveTokens=false` cookie sessions, JSON `401`/`403` `ProblemDetails`, and CSRF protection (`Sec-Fetch-Site`, `Origin`, `X-Requested-With: ServiceBrokerWebUi`) on mutating cookie requests. |
| **`ForwardedHeaders`** | `ServiceBrokerManagementForwardedHeaders` | Fail-closed trusted reverse-proxy identity headers (`X-Forwarded-User` / `X-Forwarded-Roles`) verified against the raw TCP peer IP captured before `UseForwardedHeaders` using `TrustedProxies`/`TrustedNetworks` (catch-all `0.0.0.0/0` and `::/0` rejected at startup). |

Starting outside `Development` with `RequireHttpsMetadata = false` (`JwtBearer`/`OpenIdConnect`) or `RequireHttpsForwardedProto = false` (`ForwardedHeaders`) emits `Warning` `EventId 6102`. Auth and RBAC events are audited via `EventId 6103`–`6108` and bounded-cardinality metrics (`servicebroker.auth.attempts`, `servicebroker.authz.denied`).

**Hierarchical RBAC Matrix** (custom IdP role names map via `ServiceBroker:Security:Management:Roles`):

| Tier / Policy | Default Roles | Allowed Endpoints |
| :--- | :--- | :--- |
| **Always Anonymous** | *(any)* | `GET /health/live`, `GET /health/ready`, `GET /` (static data-free SPA shell), `GET /api/v1/auth/me`, `GET /api/v1/auth/login`, `POST /api/v1/auth/logout` |
| **`Viewer`** (`ServiceBrokerManagementViewer`) | `viewer`, `operator`, `admin` | `GET /api/v1/diagnostics/overview`, `GET /api/v1/subscriptions`, `GET /api/v1/topology/script`, `GET /api/v1/endpoints/{name}/dlq`, `GET /api/v1/scheduled`, `GET /openapi/v1.json` |
| **`Operator`** (`ServiceBrokerManagementOperator`) | `operator`, `admin` | All `Viewer` routes + `POST /api/v1/topology/validate`, `POST /api/v1/endpoints/{name}/dlq/replay`, `DELETE /api/v1/endpoints/{name}/dlq`, `DELETE /api/v1/scheduled/{tokenId}`, `DELETE /api/v1/subscriptions` |
| **`Admin`** (`ServiceBrokerManagementAdmin`) | `admin` | All `Operator` routes + `POST /api/v1/admin/cleanup-dialogs` |
| **`PayloadReader`** *(overlay)* | `payload-reader`, `payloadreader`, `admin` | Unredacted payloads and sensitive headers on `GET /api/v1/endpoints/{name}/dlq` and `GET /api/v1/scheduled` (and `PayloadInspectionEnabled` on overview) **only** when `EnablePayloadInspection = true` |

**Capability Discovery & Defense-in-Depth Precedence:**
- `GET /api/v1/auth/me` always returns `200 OK` `ManagementAuthMeDto` with `Cache-Control: no-store` and effective `ManagementCapabilitiesDto` flags (`CanView`, `CanExportTopologyScript`, `CanValidateTopology`, `CanReplayDlq`, `CanPurgeDlq`, `CanCancelScheduled`, `CanDeleteSubscriptions`, `CanCleanupDialogs`, `CanInspectPayloads`) plus optional OIDC `LoginUrl`/`LogoutUrl`.
- Operational flags **always override** granted RBAC roles: `ReadOnlyMode = true` returns `403 Forbidden` for both `Operator` and `Admin` on all mutating routes (while keeping `POST /api/v1/topology/validate` permitted), `AllowAdministrativeDialogCleanup = false` blocks `POST /api/v1/admin/cleanup-dialogs` even for `Admin`, and `EnablePayloadInspection = false` redacts payloads for all roles including `Admin` and `PayloadReader`.

**Embedded WebUI Security:**
- `GET /` serves `monitoring.html` with `Cache-Control: no-store`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, and a strict startup-computed SHA-256 script-hash `Content-Security-Policy` (`script-src 'self' 'sha256-...'` — zero `'unsafe-inline'` in `script-src`, zero external scripts, and zero inline `onclick`/`onchange` handlers).
- In `ApiKey` and `JwtBearer` modes, the SPA stores entered credentials strictly in **`sessionStorage`** (never URL query strings, `localStorage`, or `document.cookie`), bootstraps capabilities from `/api/v1/auth/me`, and hides/disables unauthorized or read-only actions.

### Securing the gRPC Data Plane

Configure `ServiceBroker:Security:Grpc` on `ServiceBroker.Net.Service` to protect the gRPC listener (`:5001`) with `ApiKey` (constant-time SHA-256 verification), `JwtBearer`, or `MutualTls`. **`Mode = None` remains the default** for backward compatibility and emits a startup `Warning` (`EventId 6001`) outside `Development`.

```json
{
  "ServiceBroker": {
    "HttpPort": 5000,
    "GrpcPort": 5001,
    "Security": {
      "Grpc": {
        "Mode": "JwtBearer",
        "RequireTls": true,
        "ImplicitRegisterEndpointForConsumers": true,
        "Tls": {
          "CertificatePath": "/certs/broker.pfx",
          "CertificatePassword": ""
        },
        "JwtBearer": {
          "Authority": "https://login.example.com",
          "Audience": "servicebroker-api",
          "RequireHttpsMetadata": true
        },
        "Policies": [
          {
            "Principal": "checkout-api",
            "AllowSend": ["orders", "payments-*"],
            "AllowPublish": ["urn:message:orders:*"],
            "AllowRequest": ["orders"],
            "AllowScheduleSend": ["orders"],
            "AllowSchedulePublish": ["urn:message:orders:*"],
            "AllowCancelSchedule": true
          },
          {
            "Principal": "orders-worker",
            "AllowConsume": ["orders"],
            "AllowPublish": ["urn:message:orders:*"]
          }
        ]
      }
    }
  }
}
```

> **Dual-Port Kubernetes Guidance:** Keep `:5000` (anonymous `/health/live`, `/health/ready`, `/`, `/api/v1/*`) isolated on an internal control-plane network and expose `:5001` as the TLS/mTLS gRPC data plane. TLS and client certificate requirements apply **strictly** to `:5001`, so Kubernetes kubelet probes continue working without client certificates. `MutualTls` mode **requires separate ports** (`GrpcPort != HttpPort`) and fails startup validation otherwise. When `RequireTls` is `true`, cleartext `ApiKey`/`JwtBearer` startup fails validation; when `false`, cleartext mode emits a startup `Warning` (`EventId 6002`).

Once `Mode != None`, authorization is **deny-by-default**: every unary RPC (including `ScheduleMessage` and `CancelScheduledMessage`), `ConsumeStream` handshake, and in-stream `DeliveryAck` downstream send/publish/schedule is authorized against the stream's authenticated principal before SQL execution. Setting `ImplicitRegisterEndpointForConsumers = false` requires explicit `AllowRegisterEndpoint` grants instead of inferring them from `AllowConsume`.

Configure matching credentials on `ServiceBroker.Net.Client` (credentials require `https://` unless `AllowInsecureCredentials = true`):

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("https://broker.internal:5001");
        opt.UseApiKey(apiKey);                                         // x-sb-api-key header
        // opt.UseBearerTokenProvider(ct => tokenService.GetTokenAsync(ct)); // live per-call JWT rotation
        // opt.UseClientCertificate(clientCert);                       // mTLS (caller-owned cert)
    });
});
```

---

## Developer Quickstart: Using `ServiceBroker.Net.Client`

Install the client SDK from **NuGet.org** (`ServiceBroker.Net.Abstractions` is automatically installed as a transitive dependency):

### Namespace Quick Reference

| Package | Namespace | Purpose |
| :--- | :--- | :--- |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Messaging` | Core messaging contracts (`IBus`, `IMessageScheduler`, `ScheduledMessageHandle`, `IPublishEndpoint`, `ISendEndpointProvider`, `IConsumer<TMessage>`, `Batch<TMessage>`, `BatchCompletionMode`, `BatchOptions`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `Response<TResponse>`, `Fault`, `Fault<TMessage>`, `ReceiveContext`, and `I*Observer` lifecycle observer interfaces) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Protocol` | Canonical wire & DLQ models (`MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`, `ServiceBrokerHeaders`) and URN message identity (`[MessageType]`) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Exceptions` | Domain exception types (`RequestTimeoutException`, `RequestFaultException`, `MessageSerializationException`, `CircuitBreakerOpenException`, `BrokerAuthenticationException`, `BrokerAuthorizationException`, `TemporaryEndpointLimitExceededException`, `ServiceBrokerException`) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Diagnostics` | OpenTelemetry `ActivitySource` (`ServiceBroker.Net`), `Meter` metrics (including resilience transitions, temporary endpoint metrics with `"tmp:*"` label, rejections & rate-limit waits), & secret redaction |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Management` | Management REST API & diagnostics DTO contracts |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client` | `AddServiceBrokerClient(...)` DI registration & client runtime |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Configuration` | Client configuration, retry/redelivery, kill switch, circuit breaker, rate limiting, `ConsumerDefinition<T>`, `ITemporaryEndpointConfigurator`, and receive endpoint configurators |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Health` | Health check integration for broker gRPC connectivity |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Extensibility` | Additive extensibility seams for outbox/inbox providers (`IBrokerOutgoingSink`, `IBrokerConsumeOutgoingScope`, `IBrokerEnvelopePreparer`, `IRawBrokerTransportDispatcher`) |
| `ServiceBroker.Net.Outbox.Abstractions` | `ServiceBroker.Net.Outbox` | Provider-agnostic outbox/inbox contracts (`IOutboxStore`, `IInboxStore`, `IOutboxMessageBuffer`, `IOutboxDeliveryService`), records, `OutboxOptions`, and `ServiceBrokerOutboxMetrics` |
| `ServiceBroker.Net.Sagas` | `ServiceBroker.Net.Sagas` | `ISagaState`, `ServiceBrokerStateMachine<TState>`, `SagaDefinition<TState>`, `AddSagaStateMachine`, `ConfigureSaga`, `InMemoryRepository`, activities, correlation, scheduling, and diagnostics (`9001`–`9010`) |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore` | `AddEntityFrameworkOutbox<TDbContext>(...)`, `UseEntityFrameworkInbox<TDbContext>()`, and `EntityFrameworkRepository<TState, TDbContext>(...)` fluent registration extensions |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore.Configuration` | `AddServiceBrokerOutboxInboxEntities(...)`, `OutboxModelOptions`, `IEntityFrameworkOutboxConfigurator`, `EfCoreOutboxOptions`, `AddServiceBrokerSagaState<TState>(...)`, `SagaClassMap<TState>`, `SagaModelOptions<TState>`, and `EfCoreSagaRepositoryOptions` |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore.Entities` | `OutboxMessage` and `InboxState` EF Core persistence entities |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore.Locking` | `IOutboxLockStrategy`, `ISagaLockStrategy`, SQL Server, PostgreSQL, Generic, and AutoDetect lock strategies |
| `ServiceBroker.Net.Testing` | `ServiceBroker.Net.Testing` | `AddServiceBrokerTestHarness(...)`, `ITestHarness`, `IConsumerTestHarness<TConsumer>`, `ISagaStateMachineTestHarness<TStateMachine, TState>`, and awaitable probe lists (`Sent`, `Published`, `Scheduled`, `Consumed`, `Faulted`, `DeadLettered`, `Created`, `Sagas`) |

```bash
# For publisher, sender, and consumer applications:
dotnet add package ServiceBroker.Net.Client

# For shared message contract / DTO-only libraries (zero gRPC/Protobuf dependencies):
dotnet add package ServiceBroker.Net.Abstractions

# For zero-Docker in-memory consumer/publisher unit tests:
dotnet add package ServiceBroker.Net.Testing

# Sagas & Transactional Outbox / Consumer Inbox (upcoming NuGet packages; use ProjectReference until published):
# dotnet add package ServiceBroker.Net.Sagas
# dotnet add package ServiceBroker.Net.Outbox.Abstractions
# dotnet add package ServiceBroker.Net.EntityFrameworkCore
```

### Step 1: Define Shared Message Contracts (`ServiceBroker.Net.Abstractions`)

Put message contracts in a shared contracts assembly referencing **only** `ServiceBroker.Net.Abstractions`. Annotate contracts with a stable URN via `[MessageType]` so services can evolve independently without CLR type coupling:

```csharp
using ServiceBroker.Net.Protocol;

namespace MyCompany.Orders.Contracts;

[MessageType("urn:message:orders:submit-order:v1")]
public sealed record SubmitOrder(string OrderId, string CustomerId, decimal TotalAmount);

[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(string OrderId, decimal TotalAmount, DateTimeOffset SubmittedAt);

[MessageType("urn:message:orders:get-order-status:v1")]
public sealed record GetOrderStatus(string OrderId);

[MessageType("urn:message:orders:order-status-reply:v1")]
public sealed record OrderStatusReply(string OrderId, string Status);
```

---

### Step 2: Publisher / Sender Application (ASP.NET Core Web API or Producer Service)

Register the client SDK in `Program.cs`—notice there is **no SQL connection string** anywhere in your app:

```csharp
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri(
            builder.Configuration["ServiceBroker:GrpcAddress"] ?? "http://localhost:5001");
        opt.ApplicationName = "checkout-api";
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

var app = builder.Build();
```

Inject `IBus` (singleton), `IPublishEndpoint` (scoped), `ISendEndpointProvider` (scoped), or `IRequestClient<TRequest>` (scoped) into your endpoints or services:

```csharp
// 1. Point-to-Point Command (with optional PartitionKey for strict per-order FIFO ordering)
app.MapPost("/orders", async (SubmitOrder cmd, ISendEndpointProvider endpoints, CancellationToken ct) =>
{
    ISendEndpoint ordersQueue = await endpoints.GetSendEndpointAsync("orders", ct);
    await ordersQueue.SendAsync(
        cmd,
        ctx =>
        {
            ctx.PartitionKey = cmd.OrderId;          // Guarantees strict FIFO for this OrderId
            ctx.TimeToLive = TimeSpan.FromMinutes(30);
        },
        ct);

    return Results.Accepted($"/orders/{cmd.OrderId}");
});

// 2. Atomic Multi-Message Batch (all messages commit in ONE SQL Server transaction)
app.MapPost("/orders/batch", async (IReadOnlyList<SubmitOrder> commands, ISendEndpointProvider endpoints, CancellationToken ct) =>
{
    ISendEndpoint ordersQueue = await endpoints.GetSendEndpointAsync("orders", ct);
    await ordersQueue.SendBatchAsync(commands, ctx => ctx.PartitionKey = ctx.Message.OrderId, ct);
    return Results.Accepted();
});

// 3. Pub/Sub Event Broadcast (fans out via native SQL multicast to all subscribed endpoints)
app.MapPost("/orders/{orderId}/notify", async (string orderId, IPublishEndpoint publisher, CancellationToken ct) =>
{
    await publisher.PublishAsync(new OrderSubmitted(orderId, 149.95m, DateTimeOffset.UtcNow), ct);
    return Results.Ok();
});

// 4. Synchronous-style Asynchronous Request / Response
app.MapGet("/orders/{orderId}/status", async (string orderId, IBus bus, CancellationToken ct) =>
{
    IRequestClient<GetOrderStatus> client = bus.CreateRequestClient<GetOrderStatus>("orders", TimeSpan.FromSeconds(10));
    Response<OrderStatusReply> reply = await client.GetResponseAsync<OrderStatusReply>(new GetOrderStatus(orderId), ct);
    return Results.Ok(reply.Message);
});

app.Run();
```

---

### Step 3: Consumer Worker Application

Implement `IConsumer<TMessage>`. Each delivered message executes inside a fresh DI `AsyncServiceScope`:

```csharp
using ServiceBroker.Net.Messaging;

public sealed class OrderCommandConsumer(ILogger<OrderCommandConsumer> logger)
    : IConsumer<SubmitOrder>, IConsumer<GetOrderStatus>
{
    public async Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
    {
        SubmitOrder order = context.Message;
        logger.LogInformation("Processing order {OrderId} (CorrelationId={CorrelationId})", order.OrderId, context.CorrelationId);

        // Atomic Consume-and-Forward:
        // This downstream PublishAsync buffers until ConsumeAsync succeeds and commits
        // atomically in the EXACT same SQL transaction as the incoming RECEIVE!
        // If this consumer throws or retries, buffered downstream messages are automatically discarded.
        await context.PublishAsync(
            new OrderSubmitted(order.OrderId, order.TotalAmount, DateTimeOffset.UtcNow),
            cancellationToken);
    }

    public Task ConsumeAsync(ConsumeContext<GetOrderStatus> context, CancellationToken cancellationToken = default) =>
        context.RespondAsync(new OrderStatusReply(context.Message.OrderId, "Processing"), cancellationToken);
}

public sealed class BillingEventConsumer(ILogger<BillingEventConsumer> logger) : IConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(ConsumeContext<OrderSubmitted> context, CancellationToken cancellationToken = default)
    {
        logger.LogInformation("Billing received OrderSubmitted for {OrderId}", context.Message.OrderId);
        return Task.CompletedTask;
    }
}
```

Register receive endpoints, concurrency, and retry policies in the worker's `Program.cs`:

```csharp
using System.ComponentModel.DataAnnotations;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Health;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri(
            builder.Configuration["ServiceBroker:GrpcAddress"] ?? "http://localhost:5001");
        opt.ApplicationName = "orders-worker";
    });

    // Receive endpoint for commands & requests ("orders" -> SQL queue [sb].[q_orders] + [sb].[q_orders_dlq])
    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConcurrencyLimit = 8;        // Parallel gRPC credits / SQL conversation-group workers
        ep.ReceiveBatchSize = 1;        // Increase (e.g., 10) for ultra-high throughput fast handlers
        ep.ConfigureConsumer<OrderCommandConsumer>();

        // Tier 1: Fast in-process retries (0 SQL rollbacks; buffered sends cleared between attempts)
        ep.UseImmediateRetry(r => r
            .Exponential(retryLimit: 3, minInterval: TimeSpan.FromMilliseconds(100), maxInterval: TimeSpan.FromSeconds(2))
            .Ignore<ValidationException>());

        // Tier 2: Durable SQL Server BEGIN CONVERSATION TIMER delayed redelivery (releases queue lock immediately)
        ep.UseDelayedRedelivery(r => r
            .Intervals(TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)));
    });

    // Independent Pub/Sub subscriber endpoint ("billing" automatically subscribes to OrderSubmitted in [sb].[Subscriptions])
    cfg.ReceiveEndpoint("billing", ep =>
    {
        ep.ConcurrencyLimit = 4;
        ep.ConfigureConsumer<BillingEventConsumer>();
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

var host = builder.Build();
await host.RunAsync();
```

When the worker starts, `ServiceBroker.Net.Client` automatically registers its endpoints and event subscriptions with `ServiceBroker.Net.Service`, opens credit-gated HTTP/2 `ConsumeStream` channels, sends automatic delivery lease heartbeats for long-running consumers, reconnects automatically if the broker restarts, and drains in-flight work cleanly on `SIGTERM`.

For client-side resilience (**Kill Switch**, **Circuit Breaker**, **Rate Limiting** with `FixedWindow`/`SlidingWindow`/`TokenBucket` — zero extra NuGet packages, `TimeProvider`-native) and convention-based **`ConsumerDefinition<TConsumer>`** registration, see [`src/ServiceBroker.Net.Client/README.md`](src/ServiceBroker.Net.Client/README.md). Each resilience policy can be configured globally on `IServiceBrokerClientConfigurator` (with independent per-endpoint runtime state) or overridden/opted out via `.None()` per endpoint or consumer definition.

### Batch Consumers (`IConsumer<Batch<T>>`)

Implement `IConsumer<Batch<TMessage>>` to collect up to `MessageLimit` messages (or flush when `TimeLimit` elapses or during graceful shutdown) while preserving broker-held SQL transaction durability and delivery lease heartbeating:

```csharp
builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://broker.internal:5001"));

    bus.ReceiveEndpoint("telemetry-ingest", ep =>
    {
        ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
        {
            batch.MessageLimit = 50;                      // Default: 100 (valid: 1..1000)
            batch.TimeLimit = TimeSpan.FromSeconds(1);    // Default: 1s (valid: > 0 and <= 30s)
            batch.ConcurrencyLimit = 2;                   // Default: 1 (valid: 1..64)
        });
    });
});

public sealed class TelemetryBatchConsumer(ITelemetryRepository repository)
    : IConsumer<Batch<TelemetryEvent>>
{
    public async Task ConsumeAsync(ConsumeContext<Batch<TelemetryEvent>> context, CancellationToken cancellationToken)
    {
        IReadOnlyList<TelemetryEvent> items = [.. context.Message.Select(static item => item.Message)];
        await repository.BulkInsertAsync(items, cancellationToken);
    }
}
```

Batch endpoints opt into broker pipelined delivery via the additive protobuf field `allow_pipelined_batch_delivery = 7` on `ConsumeStreamInit` (defaults to `false`, leaving non-batch streams unchanged). SQL Server schema stays at **`CurrentSchemaVersion = 3`** with zero new tables, queues, DDL grants, or Monitoring WebUI changes. See [`src/ServiceBroker.Net.Client/README.md`](src/ServiceBroker.Net.Client/README.md) for validation rules, outgoing buffer semantics, and [`docs/operations-runbook.md`](docs/operations-runbook.md) for credit/worker/transaction-log sizing.

### Temporary / Per-Instance Fan-Out Endpoints

Use `TemporaryEndpoint(...)` when every running replica of a service needs its own isolated copy of published broadcast events (for example, in-memory cache invalidation or live configuration reload):

```csharp
builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("https://broker.internal:5001");
        opt.ApplicationName = "catalog-api";
    });

    // Generates deterministic tmp-cache-sync-{hash12} per ClientInstanceId
    bus.TemporaryEndpoint("cache-sync", ep =>
    {
        ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2); // Default: 5 minutes
        ep.EnableDeadLetterQueue = false;                // Default: false for transient fan-out
        ep.PublishFaults = false;
        ep.ConfigureConsumer<CacheInvalidatedConsumer>();
    });
});
```

On graceful shutdown, the client drains in-flight messages, closes `ConsumeStream`, and calls `UnregisterEndpoint` so the broker tears down subscriptions, dialogs, and SQL objects cleanly without `WITH CLEANUP`. Crashed instances are reaped automatically once `TtlAfterDisconnect` expires. In the Monitoring WebUI (`/`), ephemeral endpoints appear in a dedicated **Ephemeral Fan-Out Endpoints** panel separate from durable queues, with UTC expiry, remaining TTL, owner instance ID, and DLQ status.

### Message Scheduling & Cancellation (`IMessageScheduler`)

Schedule durable delayed sends and publishes directly via `IBus` (singleton), scoped `IMessageScheduler`, `ConsumeContext` inside `IConsumer<T>`, or by setting `SendContext.ScheduledEnqueueTime`. Backed natively by SQL Server `BEGIN CONVERSATION TIMER` on `[sb].[q_scheduler]` with zero polling:

```csharp
// 1. Schedule & cancel via IBus (singleton) or scoped IMessageScheduler
ScheduledMessageHandle sendHandle = await bus.ScheduleSendAsync(
    "orders",
    TimeSpan.FromMinutes(15),
    new SubmitOrder("ORD-42", "CUST-7", 89.50m));

ScheduledMessageHandle publishHandle = await bus.SchedulePublishAsync(
    DateTimeOffset.UtcNow.AddHours(1),
    new OrderSubmitted("ORD-42", 89.50m, DateTimeOffset.UtcNow));

bool cancelled = await bus.CancelScheduledAsync(sendHandle.TokenId);

// 2. Transparent scheduling via SendContext.ScheduledEnqueueTime
ISendEndpoint orders = await endpoints.GetSendEndpointAsync("orders");
await orders.SendAsync(
    new SubmitOrder("ORD-43", "CUST-7", 25.00m),
    ctx => ctx.ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddMinutes(5));

// 3. Atomic consume-and-schedule inside IConsumer<T> (commits on DeliveryAck)
public async Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken ct = default)
{
    await context.SchedulePublishAsync(
        TimeSpan.FromMinutes(30),
        new OrderSubmitted(context.Message.OrderId, context.Message.TotalAmount, DateTimeOffset.UtcNow),
        cancellationToken: ct);
}
```

### Automatic `Fault<T>` Event Publishing & Lifecycle Observers

Enable opt-in `Fault<TMessage>` publishing globally or per endpoint/`ConsumerDefinition<T>` to react asynchronously when non-RPC consumers fail terminally and route to the DLQ—committed in the **same SQL Server transaction** as the dead-letter write—and attach lightweight singleton lifecycle observers:

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("http://localhost:5001");
        opt.PublishFaults = true; // Opt-in default: false
    });

    // Singleton DI-registered lifecycle observers (deduplicated via TryAddEnumerable)
    cfg.AddBusObserver<TelemetryBusObserver>();
    cfg.AddReceiveObserver<TelemetryReceiveObserver>();
    cfg.AddConsumeObserver<TelemetryConsumeObserver>();
    cfg.AddSendObserver<TelemetrySendObserver>();
    cfg.AddPublishObserver<TelemetryPublishObserver>();

    cfg.ReceiveEndpoint("fault-alerts", ep =>
    {
        ep.ConfigureConsumer<SubmitOrderFaultConsumer>(); // IConsumer<Fault<SubmitOrder>>
        ep.ConfigureConsumer<CatchAllFaultConsumer>();    // IConsumer<Fault>
    });
});

// Dynamic runtime observer subscription (thread-safe, idempotent IDisposable)
using IDisposable subscription = bus.ConnectConsumeObserver(new DiagnosticConsumeObserver());
```

See [`src/ServiceBroker.Net.Client/README.md`](src/ServiceBroker.Net.Client/README.md) for `PublishFaults` precedence, stack-trace redaction (`IncludeStackTraceInDeadLetters`), polymorphic `IConsumer<Fault<TBase>>`, and observer exception isolation.

### Step 4: Fast In-Memory Unit Testing (`ServiceBroker.Net.Testing`)

Test consumers, publishers, filters, retries, upcasters, and request clients through the real `ServiceBroker.Net.Client` pipeline with zero Docker or SQL Server dependencies:

```csharp
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Testing;

var services = new ServiceCollection();
services.AddServiceBrokerTestHarness(cfg =>
{
    cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<OrderCommandConsumer>());
    cfg.ReceiveEndpoint("billing", ep => ep.ConfigureConsumer<BillingEventConsumer>());
});

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

ISendEndpoint orders = await harness.Bus.GetSendEndpointAsync("orders");
await orders.SendAsync(new SubmitOrder("ORD-1", "CUST-9", 49.95m));

IConsumerTestHarness<OrderCommandConsumer> consumerHarness = harness.GetConsumerHarness<OrderCommandConsumer>();
Assert.IsTrue(await consumerHarness.Consumed.AnyAsync<SubmitOrder>(m => m.OrderId == "ORD-1"));
Assert.IsTrue(await harness.Consumed.AnyAsync<OrderSubmitted>(m => m.OrderId == "ORD-1"));
```

See [`src/ServiceBroker.Net.Testing/README.md`](src/ServiceBroker.Net.Testing/README.md) for virtual `TimeProvider` delayed-retry testing, overriding an existing `AddServiceBrokerClient(...)` registration, poison-message simulation, and raw corrupt-envelope injection.

### Optional: Transactional Outbox & Consumer Inbox (`ServiceBroker.Net.EntityFrameworkCore`)

To eliminate dual-writes between your application's own database and ServiceBroker.NET (strictly inside your app's `DbContext`, never inside `[sb]`, per `ADR-011` / `ADR-001`), map `OutboxMessages` and `InboxStates` and enable the EF Core outbox/inbox middleware:

```csharp
// In your domain DbContext.OnModelCreating:
modelBuilder.AddServiceBrokerOutboxInboxEntities();

// In Program.cs:
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://localhost:5001"));

    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o =>
    {
        o.UseBusOutbox();  // Scoped IPublishEndpoint / ISendEndpointProvider write to OutboxMessages; singleton IBus bypasses
        o.UseSqlServer();  // Or UsePostgres(), UseGenericPolling(), AutoDetect (default), UseLockStrategy<T>()
    });

    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConfigureConsumer<OrderCommandConsumer>();
        ep.UseEntityFrameworkInbox<OrdersDbContext>(); // Deduplicates by (MessageId, EndpointName); zero double-send
    });
});
```

Inside `UseEntityFrameworkInbox<TDbContext>()`, downstream `context.*` and DI-injected `IPublishEndpoint` / `ISendEndpointProvider` calls write exclusively to `OutboxMessages` (zero piggybacked sends/publishes on `DeliveryAck`), while `context.RespondAsync(...)` remains buffered on `DeliveryAck`. See [`src/ServiceBroker.Net.EntityFrameworkCore/README.md`](src/ServiceBroker.Net.EntityFrameworkCore/README.md) and [`src/ServiceBroker.Net.Outbox.Abstractions/README.md`](src/ServiceBroker.Net.Outbox.Abstractions/README.md) for full details.

### Optional: Sagas & State Machines (`ServiceBroker.Net.Sagas`)

Model long-running workflows with compile-time-generic state machines, durable timeouts, fork-join `CompositeEvent`, parameterized `CorrelateBy`, and atomic Saga + Outbox + Inbox commits:

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://localhost:5001"));
    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o => o.UseBusOutbox());
    cfg.UseEntityFrameworkInbox<OrdersDbContext>();

    cfg.AddSagaStateMachine<OrderStateMachine, OrderState>()
        .EntityFrameworkRepository<OrderState, OrdersDbContext>(); // or .InMemoryRepository()

    cfg.ConfigureEndpoints(); // single shared convention endpoint (e.g. "order")
});
```

See [`src/ServiceBroker.Net.Sagas/README.md`](src/ServiceBroker.Net.Sagas/README.md) for the complete `OrderStateMachine` quickstart, DSL reference, scheduling/stale-token protection, `PartitionKey = CorrelationId` ordering guidance, observability (`9001`–`9010`), and `ITestHarness` testing.

---

## Optional: TestBench Stack (E2E REST API & MCP Server for AI Agents)

For non-production staging, E2E testing, and AI-assisted debugging, the repository includes **`ServiceBroker.Net.TestBench`**—a separate non-production Linux container exposing both an OpenAPI REST API (`/api/testbench/...`) and a **Streamable HTTP MCP server** (`/mcp`):

```bash
# 1. Start SQL Server and create the guarded TestBench database (sb_test_e2e) with Service Broker enabled
MSSQL_SA_PASSWORD="ServiceBroker!Dev2026" \
  docker compose -f deploy/docker-compose.service.yml --profile local-sql up -d mssql

docker compose -f deploy/docker-compose.service.yml exec -T mssql \
  /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "ServiceBroker!Dev2026" -C \
  -Q "IF DB_ID('sb_test_e2e') IS NULL BEGIN CREATE DATABASE [sb_test_e2e]; ALTER DATABASE [sb_test_e2e] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE; END"

# 2. Point ServiceBroker.Net.Service at the same sb_test_e2e database and start the full TestBench stack
MSSQL_SA_PASSWORD="ServiceBroker!Dev2026" \
SERVICEBROKER_SQL_CONNECTION="Server=mssql,1433;Database=sb_test_e2e;User Id=sa;Password=ServiceBroker!Dev2026;Encrypt=True;TrustServerCertificate=True;Max Pool Size=128;" \
  docker compose -f deploy/docker-compose.service.yml -f deploy/docker-compose.testbench.yml --profile local-sql up -d --build
```

- **TestBench MCP Endpoint (Streamable HTTP):** `http://localhost:5100/mcp`
- **MCP Tools:** `get_pipeline_overview`, `query_sql_broker_dmvs`, `peek_dlq`, `seed_test_messages`, `configure_test_consumer`, `get_captured_deliveries`, `replay_dlq`, `inject_guarded_fault` *(destructive SQL actions are guarded by `TestBench__AllowedTestDatabasePrefix=sb_test_`)*

> Never deploy `ServiceBroker.Net.TestBench` to production environments.

---

## Building & Running Tests from Source

Requires the **`.NET 10` SDK** (and Docker for Integration / E2E / Performance tests):

```bash
# Verify formatting (matches CI & .editorconfig)
dotnet format ServiceBroker.Net.slnx --verify-no-changes

# Build Release (0 warnings, warnings-as-errors enabled)
dotnet build ServiceBroker.Net.slnx --configuration Release

# Fast zero-dependency Unit tests (< 15s)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Unit

# Real SQL Server 2019 & 2022 Integration tests (Testcontainers.MsSql)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Integration

# Full Containerized Docker E2E tests (Service + TestBench + MSSQL + MCP)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=E2E

# Performance & Soak verification suite (latency, throughput, scale-out, soak)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Performance
```

---

## Documentation

- **[DBA & Operations Runbook](docs/operations-runbook.md)** — Least-privilege SQL setup, Kubernetes probes, WebUI security isolation, OpenTelemetry, and incident procedures.
- **[NuGet Publishing & Release Pipeline](docs/nuget-publishing-spec.md)** — Automated MinVer tag-based releases (`client/vX.Y.Z`) and NuGet.org Trusted Publishing (OIDC).
- **[Testing NuGet Publishing Workflow](.github/workflows/publish-testing-nuget.yml)** — Automated MinVer tag-based (`testing/vX.Y.Z`) `ServiceBroker.Net.Testing` releases to NuGet.org via Trusted Publishing (OIDC).
- **[Sagas NuGet Publishing Workflow](.github/workflows/publish-sagas-nuget.yml)** — Automated MinVer tag-based (`sagas/vX.Y.Z`) `ServiceBroker.Net.Sagas` releases to NuGet.org via Trusted Publishing (OIDC).
- **[Outbox Abstractions NuGet Publishing Workflow](.github/workflows/publish-outbox-nuget.yml)** — Automated MinVer tag-based (`outbox/vX.Y.Z`) `ServiceBroker.Net.Outbox.Abstractions` releases to NuGet.org via Trusted Publishing (OIDC).
- **[EntityFrameworkCore NuGet Publishing Workflow](.github/workflows/publish-efcore-nuget.yml)** — Automated MinVer tag-based (`efcore/vX.Y.Z`) `ServiceBroker.Net.EntityFrameworkCore` releases to NuGet.org via Trusted Publishing (OIDC).
- **[Service Docker Publishing Workflow](.github/workflows/publish-service-docker.yml)** — Automated MinVer tag-based (`service/vX.Y.Z`) `linux/amd64` container image publishing to GHCR (`ghcr.io/monarch73/servicebroker.net`).
- **[Technical Specification (`SPEC-00`–`SPEC-12`) & ADRs (`ADR-001`–`ADR-013`)](docs/spec/README.md)** — Complete architecture, wire protocol, SQL Service Broker mechanics, and roadmap traceability.

## License

Released under the [MIT License](LICENSE).
