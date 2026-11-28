# 03 - System Architecture

**Document ID:** `SPEC-03`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** High-level Client–Server system architecture, 5-project solution boundaries, container deployment stacks, gRPC/REST/WebUI/MCP layers, component responsibilities, internal abstractions, and background lifecycle.

---

## 1. Architectural Overview

ServiceBroker.NET v2.0 is a **Client–Server Messaging Broker** ([ADR-011](adr/ADR-011.md)) built strictly atop **Microsoft SQL Server Service Broker** ([ADR-001](adr/ADR-001.md)):

- **`ServiceBroker.Net.Service`** runs as a Dockerized ASP.NET Core `.NET 11` Linux container and **exclusively owns** all SQL Server Service Broker interactions (`Microsoft.Data.SqlClient`, topology provisioning, pooled dialogs, multicast `SEND`, `WAITFOR (RECEIVE)`, savepoints, `DialogTimer` delayed retries, native DLQs, and per-replica reply queues). It exposes a **gRPC (HTTP/2)** broker data plane for clients and an **HTTP REST/OpenAPI + unauthenticated Monitoring & Operations WebUI** control plane ([ADR-012](adr/ADR-012.md)).
- **`ServiceBroker.Net.Client`** is a lightweight NuGet SDK embedded in producer/consumer applications. It communicates **exclusively with `ServiceBroker.Net.Service` over gRPC (HTTP/2)**—requiring zero SQL Server credentials and zero `Microsoft.Data.SqlClient` dependencies—while delivering a MassTransit-inspired developer experience (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `IConsumer<T>`, `ConsumeContext<T>`, `IRequestClient<T>`).
- **`ServiceBroker.Net.TestBench`** is a non-production ASP.NET Core `.NET 11` Linux container exposing an **E2E Orchestration REST API** and a **Streamable HTTP MCP Server** (`/mcp`) connected to **both** SQL Server (white-box inside-view DMVs, seeding, fault injection) and `ServiceBroker.Net.Service` (black-box client + management view) ([ADR-013](adr/ADR-013.md)).

```mermaid
flowchart TB
    subgraph ClientApp["Application Host (.NET 11) — ServiceBroker.Net.Client"]
        direction TB
        C_API["Public API Layer<br/>(IBus, IPublishEndpoint, ISendEndpoint, IRequestClient, IConsumer&lt;T&gt;)"]
        C_Pipe["Client Middleware &amp; Dispatch Pipeline<br/>(Filters, AsyncServiceScope, Tier-1 Immediate Retries, Atomic Outgoing Buffer, OTel)"]
        C_Grpc["gRPC Client Transport (HTTP/2)<br/>(Unary Send/Publish/Request + Bidirectional ConsumeStream + Credit Flow Control)"]
    end

    subgraph BrokerService["Docker Container: ServiceBroker.Net.Service (ASP.NET Core Linux)"]
        direction TB
        S_Grpc["gRPC Broker Server (servicebroker.v1)<br/>(Send, SendBatch, Publish, PublishBatch, Request, RegisterEndpoint, ConsumeStream)"]
        S_Http["HTTP Control Plane (No Auth — Internal Network)<br/>(Monitoring &amp; Ops WebUI + Management REST/OpenAPI + /health/*)"]

        subgraph Engine["SQL Service Broker Engine"]
            DP["Dialog Pool Manager<br/>(Pooled Dialogs, Partition Hashing, Recycling)"]
            Sub["Subscription Registry Cache<br/>(Pub/Sub Lookup + Multicast SEND)"]
            Recv["SQL Receive Workers<br/>(Credit-Gated WAITFOR RECEIVE, Savepoints, Leases, PoisonGuard)"]
            Req["Request/Response Coordinator<br/>(Service-Replica Reply Queue + Pending TCS Map)"]
            Retry["Delayed Retry Worker<br/>(DialogTimer Handler)"]
            DLQ["Dead-Letter Router &amp; Replay Engine"]
            Topo["Topology Provisioner, Validator &amp; Script Generator"]
        end

        Sql["Microsoft.Data.SqlClient<br/>(Sole SQL Connection Owner)"]
    end

    subgraph SQLServer["Microsoft SQL Server (External or Optional Bundled Container)"]
        direction TB
        Queues["Native Service Broker Queues<br/>([sb].[q_*], [sb].[q_*_dlq], [sb].[q_retry], [sb].[q_reply_*], [sb].[q_*_bus])"]
        Services["Native Services &amp; Immutable v1 Contracts<br/>(//servicebroker.net/services/*)"]
        SBEngine["Service Broker Storage Engine<br/>(Dialogs, Conversation Groups, Timers, sys.transmission_queue)"]
        Meta["Minimal Metadata Tables ([sb] schema)<br/>(SchemaVersions, Subscriptions, DialogPool, DelayedRetryState)"]
    end

    subgraph TestBench["Non-Prod Container: ServiceBroker.Net.TestBench (ASP.NET Core Linux)"]
        TB_Api["E2E Orchestration REST API (OpenAPI)<br/>+ MCP Server (Streamable HTTP /mcp)"]
    end

    C_API --> C_Pipe --> C_Grpc
    C_Grpc <-->|"gRPC over HTTP/2"| S_Grpc
    S_Grpc --> DP & Sub & Recv & Req & DLQ & Topo
    S_Http --> Topo & DLQ & Sub & Sql
    Retry --> DP
    DP & Sub & Recv & Req & Retry & DLQ & Topo --> Sql
    Sql --> Queues & Services & Meta
    Services <--> SBEngine
    Queues <--> SBEngine

    TB_Api -->|"gRPC (via Client SDK)"| S_Grpc
    TB_Api -->|"Management HTTP"| S_Http
    TB_Api -->|"Direct SQL Inside-View &amp; Fault Injection"| SQLServer
```

---

## 2. Solution & Project Boundaries (5 Projects)

The solution (`ServiceBroker.Net.slnx`) is strictly organized into **five projects** ([ADR-013](adr/ADR-013.md)):

```mermaid
flowchart LR
    Abs["ServiceBroker.Net.Abstractions<br/>(NuGet — Zero SQL / Zero gRPC)"]
    Client["ServiceBroker.Net.Client<br/>(NuGet — gRPC Client SDK)"]
    Service["ServiceBroker.Net.Service<br/>(Linux Container — Broker + WebUI)"]
    TestBench["ServiceBroker.Net.TestBench<br/>(Linux Container — REST + MCP)"]
    Tests["ServiceBroker.Net.Tests<br/>(MSTest 4.x — Unit / Integration / E2E / Perf)"]

    Client --> Abs
    Service --> Abs
    TestBench --> Abs
    TestBench --> Client
    Tests --> Abs
    Tests --> Client
    Tests --> Service
    Tests --> TestBench
```

### 2.1 `src/ServiceBroker.Net.Abstractions` (NuGet Package)
- **Purpose:** Lightweight shared interfaces, message contracts, envelope models, management/monitoring DTOs, and exceptions for domain libraries, clients, and the broker service.
- **Dependencies:** Strictly the `.NET 11` Base Class Library (`System.Text.Json`, `System.Diagnostics.DiagnosticSource`). **Zero** dependency on `Microsoft.Data.SqlClient`, `Grpc.*`, or ASP.NET Core.
- **Contains:**
  - `IBus`, `IPublishEndpoint`, `ISendEndpoint`, `ISendEndpointProvider`
  - `IConsumer<TMessage>`, `ConsumeContext`, `ConsumeContext<TMessage>`, `ServiceBrokerReceiveInfo`
  - `IRequestClient<TRequest>`, `Response<TResponse>`, `Response<T1, T2>`
  - `SendContext`, `SendContext<TMessage>`, `PublishContext<TMessage>`, `MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`
  - `[MessageType]` attribute, `IMessageSerializer`, `IMessageUpcaster`, `IMessageTypeNameFormatter`, `IEndpointNameFormatter`
  - `IConsumeFilter`, `ISendFilter`, `IPublishFilter`
  - Management & Diagnostics DTOs (`TopologyScriptResponse`, `TopologyValidationReport`, `PipelineOverviewDto`, `EndpointDiagnosticsDto`, `DeadLetterSummaryDto`, `SubscriptionDto`)
  - Complete public exception hierarchy (`ServiceBrokerException`, `ServiceBrokerConfigurationException`, `DuplicateMessageTypeException`, `ServiceBrokerNotEnabledException`, `ServiceBrokerUnsupportedEngineException`, `TopologyValidationException`, `IncompatibleSchemaVersionException`, `MessageTooLargeException`, `MessageSerializationException`, `QueueDisabledException`, `RequestTimeoutException`, `RequestFaultException`, `BrokerUnavailableException`, `DeliveryLeaseExpiredException`)

### 2.2 `src/ServiceBroker.Net.Client` (NuGet Package)
- **Purpose:** Client SDK for .NET 11 microservices and workers to publish, send, request/respond, and consume messages via `ServiceBroker.Net.Service`.
- **Dependencies:**
  - `ServiceBroker.Net.Abstractions`
  - `Grpc.Net.Client`, `Google.Protobuf`
  - `Microsoft.Extensions.DependencyInjection.Abstractions`, `Microsoft.Extensions.Hosting.Abstractions`, `Microsoft.Extensions.Logging.Abstractions`, `Microsoft.Extensions.Options`, `Microsoft.Extensions.Diagnostics.HealthChecks.Abstractions`
  - **Strictly NO `Microsoft.Data.SqlClient` reference.**
- **Contains:**
  - `AddServiceBrokerClient(...)` and `AddServiceBrokerClientHealthCheck(...)` extensions
  - `MessageTypeRegistry`, `SystemTextJsonMessageSerializer` (shared protocol helpers)
  - gRPC transport client (`GrpcBrokerClient`, `GrpcConsumeStreamWorker`, credit flow control, delivery lease heartbeats, jittered exponential reconnect backoff)
  - Consumer execution runtime (`ServiceBrokerClientHostedService`, `MessageDispatcher`, `AsyncServiceScope` per message, `ConsumePipeline`, `RetryFilter` for Tier 1 immediate retries, atomic outgoing command buffer on `ConsumeContext`)
  - `RequestClient<TRequest>`, `ServiceBrokerClientDiagnostics` (OTel `ActivitySource` + `Meter`), `ServiceBrokerClientHealthCheck`

### 2.3 `src/ServiceBroker.Net.Service` (ASP.NET Core Linux Docker Image)
- **Purpose:** Production containerized Service Broker service providing (1) the gRPC messaging broker backed by native SQL Server Service Broker and (2) an unauthenticated Monitoring & Operations WebUI + Management REST/OpenAPI API.
- **Dependencies:**
  - `ServiceBroker.Net.Abstractions`
  - `Microsoft.Data.SqlClient` (sole runtime SQL owner)
  - `Grpc.AspNetCore`, `Google.Protobuf`
  - `Microsoft.AspNetCore.OpenApi`
  - WebUI presentation assets (hosted directly in ASP.NET Core; see `OQ-08`)
- **Contains:**
  - SQL Server Service Broker engine (`SqlConnectionFactory`, `SqlServiceBrokerTransport`, `TopologyProvisioner`, `TopologyScriptGenerator`, `DialogPoolManager`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, `EndpointReceiveCoordinator`, `SavepointTransactionManager`, `DelayedRetryScheduler`, `DelayedRetryWorker`, `DeadLetterRouter`, `PoisonMessageGuard`, `ReplyEndpointManager`, `InitiatorBusCleanerWorker`)
  - gRPC server (`BrokerGrpcService` implementing `servicebroker.v1.BrokerService`, delivery lease tracker, atomic ACK commit coordinator)
  - HTTP Management & Diagnostics REST API (`/api/v1/...`, OpenAPI) replacing legacy CLI (`ADR-012`)
  - Embedded unauthenticated Pipeline Monitoring & Operations WebUI (`/` — metadata-only by default, opt-in payload peek)
  - Health checks (`/health/live`, `/health/ready`) and OTel tracing/metrics (`ActivitySource`, `Meter`)

### 2.4 `src/ServiceBroker.Net.TestBench` (Non-Production ASP.NET Core Linux Docker Image)
- **Purpose:** Dedicated test & AI-agent workbench shipping **only** the E2E Orchestration REST API (`/api/testbench/...`, OpenAPI) and the **Model Context Protocol (MCP) Server over Streamable HTTP** (`/mcp`, via `ModelContextProtocol.AspNetCore`). Connects externally to **both** SQL Server and `ServiceBroker.Net.Service`.
- **Dependencies:**
  - `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`
  - `Microsoft.Data.SqlClient` (inside-view SQL DMV inspection, test DB seeding, guarded fault injection)
  - `ModelContextProtocol.AspNetCore`, `Microsoft.AspNetCore.OpenApi`
- **Isolation Rule (`NFR-022`):** NEVER referenced by `Abstractions`, `Client`, or `Service`, and NEVER bundled into the production `ServiceBroker.Net.Service` container image.

### 2.5 `src/ServiceBroker.Net.Tests` (Unified MSTest 4.x Test Host)
- **Purpose:** Single MSTest 4.x project hosting all automated verification tiers separated via `[TestCategory(...)]`:
  - `Unit` — Fast, zero-dependency tests (`< 15s`, `NFR-013`).
  - `Integration` — Real SQL Server Service Broker engine tests (`Testcontainers.MsSql` or `SERVICEBROKER_TEST_SQL_CONNECTION`).
  - `E2E` — Full containerized `Client` ↔ `Service` ↔ `MSSQL` tests orchestrated via `ServiceBroker.Net.TestBench` REST API.
  - `Performance` — Latency, throughput, scale-out, idle DMV, and 100k soak verification suites (`NFR-002`, `NFR-004`–`NFR-008`, `NFR-018`).

---

## 3. Container Deployment Topology

```mermaid
flowchart LR
    subgraph ServiceStack["Service Stack (deploy/docker-compose.service.yml)"]
        Svc["servicebroker-service<br/>(ASP.NET Core Linux Container)<br/>HTTP :5000 (WebUI, REST, /health)<br/>gRPC :5001 (HTTP/2 Client Broker)"]
        OptSql["mssql (OPTIONAL — --profile local-sql)<br/>SQL Server 2022 Linux :1433"]
        Svc -. "Local Dev/CI" .-> OptSql
    end

    ExtSql["External SQL Server 2019/2022/2025<br/>or Azure SQL Managed Instance<br/>(Production Default)"]
    Svc ==>|"Production / External"| ExtSql

    subgraph TestBenchStack["TestBench Stack (deploy/docker-compose.testbench.yml)"]
        TB["servicebroker-testbench<br/>(ASP.NET Core Linux Container)<br/>HTTP :5100 (/api/testbench + /mcp)"]
    end

    Clients["Consumer &amp; Producer Apps<br/>(ServiceBroker.Net.Client)"] -->|"gRPC :5001"| Svc
    Operators["Operators / Browser"] -->|"WebUI :5000 (No Auth, Internal Net)"| Svc
    Tests["ServiceBroker.Net.Tests<br/>([TestCategory=E2E])"] -->|"REST :5100"| TB
    Agents["AI Coding / Ops Agents"] -->|"MCP Streamable HTTP :5100/mcp"| TB
    TB -->|"gRPC :5001 &amp; HTTP :5000"| Svc
    TB -->|"Direct SQL Inside-View"| OptSql
    TB -. "or External Test SQL" .-> ExtSql
```

- **Service Stack (`deploy/docker-compose.service.yml`):** Contains `servicebroker-service` and an **optional** `mssql` container (enabled via Compose profile `local-sql`). Passing an external `ConnectionStrings__ServiceBroker` connects directly to an existing SQL Server or Azure SQL Managed Instance without spinning up a local container (`FR-052`, `NFR-021`).
- **TestBench Stack (`deploy/docker-compose.testbench.yml`):** Ships **only** the `servicebroker-testbench` container and attaches to the Service Stack's network (or configured external URLs/connection strings) to inspect SQL Server internals + `Service` state and seed/inject test scenarios (`ADR-013`).

---

## 4. Component Responsibilities

| Component | Project | Primary Responsibility |
| :--- | :--- | :--- |
| **`MessageTypeRegistry`** | `Abstractions`/`Client`/`Service` | Maps CLR types to logical URN identifiers (`urn:message:<ns>:<name>:v<ver>`), tracks polymorphic contracts, validates uniqueness. |
| **`SystemTextJsonMessageSerializer`** | `Abstractions`/`Client`/`Service` | Serializes/deserializes `MessageEnvelope` and typed payloads to/from UTF-8 byte arrays; executes `IMessageUpcaster` chain on `Client`. |
| **`TopologyProvisioner`** | `Service` | Verifies `EngineEdition` & `is_broker_enabled = 1`, acquires `sp_getapplock`, validates or idempotently creates SQL schema, Service Broker objects, and metadata tables; tracks `[sb].[SchemaVersions]`. |
| **`TopologyScriptGenerator`** | `Service` | Generates deterministic T-SQL DDL and `--grant-role` scripts from `ITopologyModel`, served via Management API & WebUI (`NFR-020`). |
| **`DialogPoolManager`** | `Service` | Maintains reusable Service Broker dialog handles per `(InitiatorService, TargetService, Slot)` backed by `[sb].[DialogPool]`; handles `XxHash32(PartitionKey)` slot mapping, autonomous creation, error replacement, and graceful age/count recycling. |
| **`SubscriptionRegistry`** | `Service` | Upserts client-declared subscriptions into `[sb].[Subscriptions]` upon `RegisterEndpoint`; serves TTL-cached subscriber lists for multicast publishing. |
| **`MulticastPublishEndpoint`** | `Service` | Resolves deduplicated subscribers across polymorphic `messageTypes` and executes chunked native SQL multicast `SEND ON CONVERSATION (@h1, @h2, @hN)` with broken-handle recovery. |
| **`EndpointReceiveCoordinator`** | `Service` | Manages credit-gated SQL `WAITFOR (RECEIVE TOP(@batch))` worker loops for each endpoint with active gRPC client streams; holds SQL transaction + savepoints while awaiting `ACK`/`NACK` or lease expiry. |
| **`BrokerGrpcService`** | `Service` | Implements `servicebroker.v1.BrokerService` unary RPCs (`Send`, `SendBatch`, `Publish`, `PublishBatch`, `Request`, `RegisterEndpoint`) and bidirectional `ConsumeStream`. |
| **`DelayedRetryScheduler` / `Worker`** | `Service` | Writes retry state to `[sb].[DelayedRetryState]` and starts native `BEGIN CONVERSATION TIMER` on `[sb].[q_retry]`; forwards expired timers back to target queues. |
| **`DeadLetterRouter` & `PoisonMessageGuard`** | `Service` | Routes terminal/corrupt/quarantined envelopes to native `[sb].[q_{endpoint}_dlq]`; tracks repeated rollbacks/disconnects per `(Handle, Seq)` to quarantine at `< 5` rollbacks before SQL disables the queue. |
| **`ReplyEndpointManager`** | `Service` | Owns the per-replica SQL reply queue/service (`q_reply_{instanceId}` or static `ReplyEndpointName`), correlates incoming responses to pending gRPC `Request` RPC `TaskCompletionSource` awaiters. |
| **`ManagementApi` & `MonitoringWebUi`** | `Service` | Serves unauthenticated pipeline visualization, live catalog/DMV metrics, DLQ inspect/replay/purge, subscription management, script export, and gated administrative `cleanup-dialogs` (`ADR-012`). |
| **`GrpcBrokerClient` & `ConsumeStreamWorker`** | `Client` | Manages HTTP/2 gRPC channel, endpoint registration, flow-control credit window (`ConcurrencyLimit`), lease heartbeats, jittered reconnect backoff, and graceful drain. |
| **`MessageDispatcher` & `ConsumePipeline`** | `Client` | Creates `AsyncServiceScope` per message, runs `IConsumeFilter` chain + Tier 1 immediate `RetryFilter`, buffers downstream `Send`/`Publish`/`Respond` calls for atomic `ACK` commit (`FR-047`). |
| **`TestBenchRestApi` & `TestBenchMcpServer`** | `TestBench` | Connects to SQL Server + `Service` to expose E2E seeding/assertion/fault-injection REST endpoints and Streamable HTTP MCP tools with destructive-action guards (`ADR-013`, `NFR-022`). |

---

## 5. Internal Abstractions

To keep unit tests fast (`< 15s`, zero external dependencies) while avoiding over-abstraction:

1. **`ISqlConnectionFactory`** (`Service`, `TestBench`): Creates and opens `SqlConnection` instances with configured connection string and optional Entra ID / Managed Identity token hooks.
2. **`IServiceBrokerTransport`** (`Service`): Low-level T-SQL command executor (`SendAsync`, `SendMulticastAsync`, `ReceiveBatchAsync`, `BeginDialogAsync`, `EndConversationAsync`, `BeginConversationTimerAsync`). Mockable in `Unit` tests; backed by `SqlServiceBrokerTransport` in production.
3. **`ITopologyModel`** (`Service`): Immutable description of all services, queues, contracts, message types, and subscriptions driving both `TopologyProvisioner` and `TopologyScriptGenerator`.
4. **`IDialogPool`** (`Service`): Resolves active dialog handles for a target service and optional `PartitionKey`, invalidates broken handles, and handles graceful rotation.
5. **`IBrokerGrpcTransport`** (`Client`): Thin wrapper around generated gRPC stubs enabling deterministic unit testing of `Client` retry, filter, batching, and reconnect logic without network sockets.
6. **`TimeProvider`** (built-in .NET): Injected into retry schedulers, delivery lease monitors, dialog pool recycling, TTL checks, and backoff loops for 100% deterministic unit tests.

---

## 6. End-to-End Streaming Consume & Atomic ACK/NACK Execution Model

```mermaid
sequenceDiagram
    participant C as Client Host<br/>(ServiceBroker.Net.Client)
    participant S as Broker Service<br/>(ServiceBroker.Net.Service)
    participant SQL as SQL Server<br/>(Native Service Broker Queue)

    C->>S: RegisterEndpoint(endpoint, subscriptions, policies)
    S->>SQL: Ensure Topology (if AutoCreate) + Upsert [sb].[Subscriptions]
    C->>S: Open ConsumeStream + GrantCredits(ConcurrencyLimit)

    loop While Client Credits > 0 and Not Shutting Down
        S->>SQL: BEGIN TRANSACTION
        S->>SQL: WAITFOR (RECEIVE TOP(@batch) ... FROM [sb].[q_endpoint]), TIMEOUT 5000
        alt Timeout (0 rows)
            S->>SQL: COMMIT (empty tx, release immediately)
        else System Message (EndDialog / Error / DialogTimer)
            S->>SQL: Handle internally (END CONVERSATION @h) + COMMIT
        else Application Message(s)
            loop For each message i in batch
                S->>SQL: SAVE TRANSACTION sb_msg_i
                S->>C: Deliver(deliveryId, envelopeBytes, brokerInfo, leaseExpiresAt)
                opt Long Consumer Work
                    C->>S: Heartbeat(deliveryId) -> extends lease up to MaxDeliveryLeaseDuration
                end
                Note over C: AsyncServiceScope -> IConsumeFilter -> Tier 1 Immediate Retries -> IConsumer&lt;T&gt;<br/>Downstream Send/Publish/Respond buffered on ConsumeContext
                alt Client Sends ACK (with optional buffered downstream messages)
                    C->>S: Ack(deliveryId, outgoingCommands[], response?)
                    S->>SQL: Execute downstream SEND / Multicast PUBLISH / RESPOND on SAME SQL tx
                else Client Sends NACK(DelayedRedelivery)
                    C->>S: Nack(deliveryId, DelayedRedelivery, delay, fault)
                    S->>SQL: ROLLBACK TRANSACTION sb_msg_i
                    S->>SQL: INSERT DelayedRetryState + BEGIN CONVERSATION TIMER
                else Client Sends NACK(DeadLetter or Fault)
                    C->>S: Nack(deliveryId, DeadLetter/Fault, fault)
                    S->>SQL: ROLLBACK TRANSACTION sb_msg_i
                    S->>SQL: SEND ON CONVERSATION (@dlqHandle) or Request Fault Reply
                else Client Disconnects / Lease Expires / XACT_STATE() = -1
                    S->>SQL: ROLLBACK TRANSACTION (full outer rollback)
                    Note over S: Record in PoisonMessageGuard (quarantine to DLQ at 3 &lt; 5)
                end
            end
            S->>SQL: COMMIT TRANSACTION (Atomic RECEIVE + Downstream/Retry/DLQ!)
        end
    end
```

---

## 7. Startup & Graceful Shutdown Sequences

### 7.1 `ServiceBroker.Net.Service` Lifecycle
**Startup:**
1. Validate options, SQL connection string `Max Pool Size` vs. configured max SQL worker budget, and `WebUiOptions`/`ManagementOptions` (log Warning if `EnablePayloadInspection = true` outside `Development`).
2. Verify SQL Server `EngineEdition IN (2, 3, 4, 8)` and `sys.databases.is_broker_enabled = 1` (`FR-006`).
3. Run `TopologyProvisioner` (`AutoCreate` / `ValidateOnly` / `None`) and check `service_broker_guid` for `NEW_BROKER` restores.
4. Start background internal loops: `InitiatorBusCleanerWorker` (`[sb].[q_{service}_bus]`), `ReplyEndpointManager`, and `DelayedRetryWorker` (`[sb].[q_retry]`).
5. Begin listening on gRPC port (clients) and HTTP port (WebUI, Management API, `/health/live`, `/health/ready`).

**Graceful Shutdown (`SIGTERM`):**
1. Transition `/health/ready` to `Unhealthy` and send graceful stream-draining signal to connected `Client` streams so no new `WAITFOR (RECEIVE)` iterations start; cancel idle `WAITFOR` waits within `<= 2s` (`NFR-019`).
2. Wait up to `ShutdownTimeout` (default 30s) for in-flight deliveries to receive client `ACK`/`NACK` and commit cleanly.
3. Roll back any remaining timed-out SQL transactions cleanly (zero message loss), stop `DelayedRetryWorker`, `ReplyEndpointManager`, and `InitiatorBusCleanerWorker`, and exit.

### 7.2 `ServiceBroker.Net.Client` Lifecycle
**Startup (`IHostedService.StartAsync`):**
1. Validate local `MessageTypeRegistry`, consumer mappings, retry policies, and gRPC endpoint URI (fail fast before network I/O).
2. Connect gRPC channel to `ServiceBroker.Net.Service`, invoke `RegisterEndpoint` for each configured receive endpoint, and open bidirectional `ConsumeStream` loops with initial credit window `ConcurrencyLimit`.
3. If `Service` is temporarily unreachable, enter non-blocking jittered exponential reconnect backoff (`FR-024`) while surfacing `Degraded`/`Unhealthy` on `ServiceBrokerClientHealthCheck`.

**Graceful Shutdown (`IHostedService.StopAsync`):**
1. Stop issuing new flow-control credits and signal stream draining (`<= 2s` for idle streams).
2. Await completion and final `ACK`/`NACK` transmission for all in-flight `IConsumer<T>` executions up to `ShutdownTimeout` (default 30s).
3. If `ShutdownTimeout` expires, cancel consumer `CancellationToken`s and close gRPC streams so `Service` rolls back uncommitted transactions immediately.

---

## 8. Key Architectural Decisions Summary

Detailed rationale and alternatives are documented in [Architecture Decision Records (ADRs)](adr/):

- **[ADR-001](adr/ADR-001.md):** Native Service Broker as sole durable messaging transport inside `ServiceBroker.Net.Service`.
- **[ADR-002](adr/ADR-002.md):** Fixed v1 Service Broker `MESSAGE TYPE`s carrying canonical UTF-8 JSON `MessageEnvelope` with URN logical message types.
- **[ADR-003](adr/ADR-003.md):** Pooled recycled dialogs for Send/Publish (eliminates endpoint leaks; zero `WITH CLEANUP` in automated runtime code).
- **[ADR-004](adr/ADR-004.md):** Multi-worker `WAITFOR (RECEIVE TOP(N))` with dialog-pool conversation-group partitioning and `PartitionKey` affinity.
- **[ADR-005](adr/ADR-005.md):** *(Superseded by `ADR-011`)* Original embedded SQL transaction sharing; server-side savepoints and autonomous dialog pool creation carried forward into `ADR-011`.
- **[ADR-006](adr/ADR-006.md):** Unified `ITopologyModel` driving runtime `AutoCreate`/`ValidateOnly` and Management API / WebUI T-SQL script export.
- **[ADR-007](adr/ADR-007.md):** Publish/Subscribe via `[sb].[Subscriptions]` registry + native SQL Server multicast `SEND ON CONVERSATION (@h1, @h2, @hN)`.
- **[ADR-008](adr/ADR-008.md):** Four-tier reliability: Client immediate retries, Service `BEGIN CONVERSATION TIMER` delayed redelivery, `PoisonMessageGuard`, and native DLQ queues.
- **[ADR-009](adr/ADR-009.md):** Dedicated per-request dialogs and per-service-replica reply endpoints for Request/Response.
- **[ADR-010](adr/ADR-010.md):** External `.NET 11` workers (`Service` + `Client`) rather than SQL Server internal stored-procedure activation.
- **[ADR-011](adr/ADR-011.md):** Pure Client–Server Broker Architecture over gRPC (HTTP/2 streaming), broker-held transactional `RECEIVE` with explicit `ACK`/`NACK`, and atomic consume-and-forward.
- **[ADR-012](adr/ADR-012.md):** Unauthenticated Pipeline Monitoring & Operations WebUI and Management REST/OpenAPI API replacing `ServiceBroker.Net.Cli`.
- **[ADR-013](adr/ADR-013.md):** 5-project solution structure, separated Service & TestBench container stacks, Streamable HTTP MCP TestBench, and categorized unified `ServiceBroker.Net.Tests`.
