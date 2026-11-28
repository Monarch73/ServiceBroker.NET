# 03 - System Architecture

**Document ID:** `SPEC-03`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** High-level system architecture, project boundaries, component responsibilities, internal abstractions, SQL Server integration, and background worker design.

---

## 1. Architectural Overview

ServiceBroker.NET is structured as a layered .NET messaging runtime sitting directly atop **Microsoft.Data.SqlClient** and **SQL Server Service Broker**. Unlike broker-agnostic frameworks that wrap generic transport abstractions, ServiceBroker.NET's internal architecture explicitly models Service Broker's native primitives—**Services**, **Queues**, **Dialogs**, **Conversation Groups**, **System Messages**, and **Local SQL Transactions**—while exposing a clean, MassTransit-inspired public programming model.

```mermaid
flowchart TB
    subgraph App["Application Host (.NET 11)"]
        direction TB
        API["Public API Layer<br/>(IBus, IPublishEndpoint, ISendEndpoint, IRequestClient, IConsumer&lt;T&gt;)"]
        Pipe["Middleware &amp; Dispatch Pipeline<br/>(Send/Publish/Consume Filters, Retries, Telemetry, Scoping)"]
        Proto["Message Protocol Layer<br/>(Envelope, URN Type Registry, System.Text.Json Serializer)"]
        
        subgraph Runtime["Transport &amp; Background Runtime"]
            DP["Dialog Pool Manager<br/>(Pooled Dialogs, Partition Hashing, Recycling)"]
            Sub["Subscription Registry Cache<br/>(Pub/Sub Lookup + Multicast SEND)"]
            Recv["Receive Endpoint Workers (IHostedService)<br/>(WAITFOR RECEIVE Loops, Savepoints, Backoff)"]
            Req["Request/Response Coordinator<br/>(Instance Reply Queue + Pending TCS Map)"]
            Retry["Delayed Retry Worker<br/>(DialogTimer Handler)"]
            Topo["Topology Provisioner &amp; Validator<br/>(AutoCreate / ValidateOnly / Script Gen)"]
        end
        
        Sql["Microsoft.Data.SqlClient<br/>(Connection Factory &amp; Transaction Enlistment)"]
    end

    subgraph SQLServer["Microsoft SQL Server (Native Service Broker)"]
        direction TB
        Queues["Native Service Broker Queues<br/>([sb].[q_*], [sb].[q_*_dlq], [sb].[q_retry], [sb].[q_reply_*])"]
        Services["Native Services &amp; Contracts<br/>(//servicebroker.net/services/*)"]
        Engine["Service Broker Engine<br/>(Dialogs, Conversation Groups, Timers, sys.transmission_queue)"]
        Meta["Minimal Metadata Tables ([sb] schema)<br/>(SchemaVersions, Subscriptions, DialogPool, DelayedRetryState)"]
        AppTables["Application Domain Tables<br/>(Atomic ACID Transactions with SEND/RECEIVE)"]
    end

    API --> Pipe
    Pipe --> Proto
    Pipe --> DP
    Pipe --> Sub
    Pipe --> Req
    Recv --> Pipe
    Recv --> Proto
    Retry --> DP
    DP --> Sql
    Sub --> Sql
    Recv --> Sql
    Req --> Sql
    Retry --> Sql
    Topo --> Sql
    Sql --> Queues
    Sql --> Services
    Sql --> Meta
    Sql --> AppTables
    Services <--> Engine
    Queues <--> Engine
```

---

## 2. Project & Package Boundaries

To maintain clean dependency boundaries while avoiding premature micro-package proliferation, the solution (`ServiceBroker.Net.slnx`) is organized into the following projects:

```mermaid
flowchart LR
    Abstractions["ServiceBroker.Net.Abstractions"]
    Core["ServiceBroker.Net"]
    Cli["ServiceBroker.Net.Cli"]
    UnitTests["ServiceBroker.Net.Tests"]
    IntTests["ServiceBroker.Net.IntegrationTests"]
    Bench["ServiceBroker.Net.Benchmarks"]

    Core --> Abstractions
    Cli --> Core
    Cli --> Abstractions
    UnitTests --> Core
    UnitTests --> Abstractions
    UnitTests --> Cli
    IntTests --> Core
    IntTests --> Abstractions
    Bench --> Core
```

### 2.1 `src/ServiceBroker.Net.Abstractions`
- **Purpose:** Lightweight contracts package for shared message libraries and domain projects without taking a dependency on the transport runtime.
- **Dependencies:** Strictly `Microsoft.Data.SqlClient` (for strongly typed `SqlConnection`/`SqlTransaction` enlistment in `ITransactionalBus` and `IServiceBrokerDatabaseContext`) and the .NET 11 Base Class Library (`System.Text.Json`). Zero third-party dependencies.
- **Contains:**
  - `IBus`, `IPublishEndpoint`, `ISendEndpoint`, `ISendEndpointProvider`, `ITransactionalBus`, `ITransactionalBusScope`
  - `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `ConsumeContext`, `IServiceBrokerDatabaseContext`, `ServiceBrokerReceiveInfo`
  - `IRequestClient<TRequest>`, `Response<TResponse>`, `Response<T1, T2>`
  - `SendContext`, `SendContext<TMessage>`, `PublishContext<TMessage>`, `MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`
  - `[MessageType]` attribute, `IMessageSerializer`, `IMessageUpcaster`, `IMessageTypeNameFormatter`, `IEndpointNameFormatter`
  - `IConsumeFilter`, `ISendFilter`, `IPublishFilter`
  - Public exception hierarchy (`ServiceBrokerException`, `DuplicateMessageTypeException`, `ServiceBrokerNotEnabledException`, `ServiceBrokerUnsupportedEngineException`, `TopologyValidationException`, `IncompatibleSchemaVersionException`, `MessageTooLargeException`, `MessageSerializationException`, `QueueDisabledException`, `RequestTimeoutException`, `RequestFaultException`)

### 2.2 `src/ServiceBroker.Net`
- **Purpose:** Complete runtime implementation for SQL Server Service Broker.
- **Dependencies:**
  - `ServiceBroker.Net.Abstractions`
  - `Microsoft.Data.SqlClient`
  - `Microsoft.Extensions.DependencyInjection.Abstractions`
  - `Microsoft.Extensions.Hosting.Abstractions`
  - `Microsoft.Extensions.Logging.Abstractions`
  - `Microsoft.Extensions.Options`
  - `Microsoft.Extensions.Diagnostics.HealthChecks.Abstractions`
- **Contains:**
  - Configuration builders (`ServiceBrokerConfigurator`, `ReceiveEndpointConfigurator`, `RetryConfigurator`)
  - SQL Server transport (`SqlConnectionFactory`, `ServiceBrokerSender`, `ServiceBrokerReceiver`, `DialogPoolManager`, `TopologyProvisioner`, `TopologyScriptGenerator`)
  - Serialization & URN type registry (`SystemTextJsonMessageSerializer`, `MessageTypeRegistry`)
  - Consumer host (`ServiceBrokerHostedService`, `ReceiveEndpointWorker`, `MessageDispatcher`, `ConsumePipeline`)
  - Pub/Sub (`SubscriptionRegistry`, `MulticastPublishEndpoint`)
  - Request/Response (`RequestClient<T>`, `ReplyEndpointManager`)
  - Reliability (`SavepointTransactionManager`, `RetryFilter`, `DelayedRetryScheduler`, `DeadLetterRouter`, `PoisonMessageGuard`)
  - Observability (`ServiceBrokerDiagnostics`, `ServiceBrokerMetrics`, `ServiceBrokerHealthCheck`)

### 2.3 `src/ServiceBroker.Net.Cli` (Phase 11)
- **Purpose:** Packable `dotnet tool` (`servicebroker-cli`) for DBA script generation, live queue/dialog inspection, DLQ peek/replay, and administrative orphaned-dialog cleanup.
- **Dependencies:** `ServiceBroker.Net`, `System.CommandLine`.

### 2.4 Test & Benchmark Projects
- `src/ServiceBroker.Net.Tests` — Fast, isolated unit tests (MSTest 4.x; already initialized in repo).
- `src/ServiceBroker.Net.IntegrationTests` — Real SQL Server integration tests using `Testcontainers.MsSql` (MSTest 4.x).
- `src/ServiceBroker.Net.Benchmarks` — Performance & throughput benchmarks (`BenchmarkDotNet`).

---

## 3. Component Responsibilities

| Component | Layer | Primary Responsibility |
| :--- | :--- | :--- |
| **`MessageTypeRegistry`** | Protocol | Maps CLR types to logical URN identifiers (`urn:message:<namespace>:<name>:v<version>`), tracks polymorphic base/interface contracts, validates uniqueness at startup. |
| **`SystemTextJsonMessageSerializer`** | Protocol | Serializes/deserializes `MessageEnvelope` and typed payloads to/from UTF-8 byte arrays; invokes `IMessageUpcaster` chain when needed. |
| **`TopologyProvisioner`** | Transport | Verifies `is_broker_enabled = 1`, acquires `sp_getapplock`, validates or idempotently creates SQL schema, Service Broker objects, and metadata tables; tracks `[sb].[SchemaVersions]`. |
| **`TopologyScriptGenerator`** | Transport | Generates deterministic T-SQL DDL scripts from the exact same topology model used by `TopologyProvisioner` (single source of truth). |
| **`DialogPoolManager`** | Transport | Maintains reusable Service Broker dialog handles per `(InitiatorService, TargetService, Slot)` in memory backed by `[sb].[DialogPool]`; handles partition hashing, dialog creation, error replacement, and graceful age/count recycling. |
| **`SubscriptionRegistry`** | Pub/Sub | Registers consumer subscriptions in `[sb].[Subscriptions]` at startup; serves cached subscriber lists for publishers with TTL/version invalidation. |
| **`ServiceBrokerSender`** | Transport | Executes native `SEND ON CONVERSATION` (single-handle or multicast) using either an enlisted application `SqlConnection`/`SqlTransaction` or a pooled connection. |
| **`ReceiveEndpointWorker`** | Runtime | Manages `ConcurrencyLimit` async worker loops for one receive endpoint; executes `WAITFOR (RECEIVE TOP(@n))`, dispatches system vs. application messages, manages transaction/savepoint boundaries, and applies outage backoff. |
| **`MessageDispatcher`** | Runtime | Creates an `AsyncServiceScope`, resolves matching `IConsumer<T>` instances, populates `ConsumeContext<T>`, and executes the `IConsumeFilter` pipeline. |
| **`DelayedRetryScheduler`** | Reliability | Writes retry payload state to `[sb].[DelayedRetryState]` and starts a native `BEGIN CONVERSATION TIMER` dialog; runs a dedicated worker on `[sb].[q_retry]` to forward expired timers back to target queues. |
| **`DeadLetterRouter`** | Reliability | Formats dead-letter envelopes with fault metadata headers and executes `SEND` to the endpoint's native DLQ Service Broker service within the active transaction. |
| **`ReplyEndpointManager`** | Req/Resp | Provisions an instance-scoped reply queue/service on startup, runs a lightweight reply listener matching `conversation_handle` to in-memory `TaskCompletionSource` awaiters, and tears down cleanly on shutdown. |
| **`ServiceBrokerHostedService`** | Hosting | Coordinates startup order (Verify/Provision -> Sync Subscriptions -> Start Reply Listener -> Start Retry Worker -> Start Receive Workers) and graceful reverse-order shutdown. |
| **`ServiceBrokerDiagnostics`** | Observability | Owns `ActivitySource` (`ServiceBroker.Net`) and `Meter` (`ServiceBroker.Net`); provides W3C header injection/extraction helpers. |
| **`ServiceBrokerHealthCheck`** | Observability | Probes SQL connectivity, `is_broker_enabled`, queue `is_receive_enabled` flags, `sys.transmission_queue` errors, and worker heartbeat status. |

---

## 4. Internal Abstractions

To enable unit testing without a live SQL Server while avoiding over-abstraction, internal boundaries are strictly localized:

1. **`ISqlConnectionFactory`**: Creates and opens `SqlConnection` instances with configured connection string, resilience hooks, and optional token authentication (`AccessToken` / Azure Managed Identity via `Microsoft.Data.SqlClient`).
2. **`IServiceBrokerTransport`**: Low-level T-SQL command executor (`SendAsync`, `SendMulticastAsync`, `ReceiveBatchAsync`, `BeginDialogAsync`, `EndConversationAsync`, `BeginConversationTimerAsync`). Mockable in unit tests; backed by concrete `SqlServiceBrokerTransport` in production.
3. **`ITopologyModel`**: Immutable description of all services, queues, contracts, message types, and subscriptions derived from configuration. Shared by both `TopologyProvisioner` and `TopologyScriptGenerator`.
4. **`IDialogPool`**: Resolves active dialog handle(s) for a target service and optional `PartitionKey`, reports broken handles (`InvalidateHandleAsync`), and triggers graceful retirement.
5. **`IDatabaseContextAccessor`** (internal): Exposes the active `SqlConnection` and `SqlTransaction` on `ConsumeContext.Database` and bridges `ITransactionalBus` enlistment.
6. **`TimeProvider`** (built-in .NET 8+/10): Injected into retry schedulers, dialog pool recycling, TTL checks, and backoff loops for 100% deterministic unit testing without `Task.Delay` flakiness.

---

## 5. Background Processing Architecture

### 5.1 Receive Loop Execution Model

Each configured receive endpoint runs `N = ConcurrencyLimit` independent long-running async loops (`Task.Run` / `BackgroundService` child tasks). Each loop operates as follows:

```mermaid
sequenceDiagram
    participant W as Receive Worker (1 of N)
    participant SQL as SQL Server (Native Queue)
    participant P as Consume Pipeline &amp; Consumer
    participant DLQ as Native DLQ / Retry Service

    loop Until Shutdown Requested
        W->>SQL: BEGIN TRANSACTION
        W->>SQL: WAITFOR (RECEIVE TOP(@batch) conversation_group_id, conversation_handle, message_sequence_number, message_type_name, message_body FROM [sb].[q_endpoint]), TIMEOUT 5000
        alt Timeout (0 rows)
            W->>SQL: COMMIT (empty tx, release immediately)
        else System Message (EndDialog / Error / DialogTimer)
            W->>SQL: Handle System Message (e.g., END CONVERSATION @h)
            W->>SQL: COMMIT
        else Application Message(s)
            loop For each message in batch
                W->>SQL: SAVE TRANSACTION sb_msg_i
                W->>P: Execute IConsumeFilter -> IConsumer&lt;T&gt; (with active Conn/Tx)
                alt Success
                    Note over W,P: Consumer DB writes + downstream SENDs stay in tx
                else Transient Failure (Immediate Retry remaining)
                    W->>SQL: ROLLBACK TRANSACTION sb_msg_i
                    Note over W: Wait backoff, re-create savepoint &amp; retry
                else Exhausted Immediate Retries (Delayed Retry remaining)
                    W->>SQL: ROLLBACK TRANSACTION sb_msg_i
                    W->>DLQ: INSERT DelayedRetryState + BEGIN CONVERSATION TIMER
                else Non-Retryable / Exhausted All Retries
                    W->>SQL: ROLLBACK TRANSACTION sb_msg_i
                    W->>DLQ: SEND ON CONVERSATION (@dlqHandle) (Fault Envelope)
                end
            end
            W->>SQL: COMMIT TRANSACTION
        end
    end
```

### 5.2 Startup & Shutdown Lifecycle Sequence

**Startup (`IHostedService.StartAsync`):**
1. Validate configuration & `MessageTypeRegistry` (fail fast before touching DB).
2. Check connection string `Max Pool Size` vs. total `ConcurrencyLimit` (warn if tight).
3. Verify SQL Server edition & `is_broker_enabled = 1` (`FR-006`).
4. Run `TopologyProvisioner` according to `ProvisioningMode` (`AutoCreate` / `ValidateOnly` / `None`).
5. Synchronize consumer subscriptions into `[sb].[Subscriptions]` (Phase 6).
6. Start instance `ReplyEndpointManager` if Request/Response is enabled (Phase 7).
7. Start `DelayedRetryWorker` if any endpoint uses delayed retries (Phase 9).
8. Start all `ReceiveEndpointWorker` loops.

**Graceful Shutdown (`IHostedService.StopAsync`):**
1. Signal `stopAcceptingToken` so receive workers do not start new `WAITFOR RECEIVE` calls and cancel any currently idle `WAITFOR` waits.
2. Wait up to `ShutdownTimeout` (default 30s) for all in-flight message transactions to finish and commit cleanly.
3. If `ShutdownTimeout` expires, cancel `executionAbortToken` passed to consumers and rollback/dispose remaining transactions cleanly.
4. Stop `DelayedRetryWorker` and `ReplyEndpointManager` (cleanly ending any pending reply dialogs).
5. Dispose managed resources.

---

## 6. Key Architectural Decisions Summary

Detailed rationale and alternatives are documented in [Architecture Decision Records (ADRs)](adr/):

- **[ADR-001](adr/ADR-001.md):** Native Service Broker as sole messaging transport (no table-based queues).
- **[ADR-002](adr/ADR-002.md):** Single Service Broker `MESSAGE TYPE` carrying UTF-8 JSON `MessageEnvelope` with URN logical message types (works around immutable SQL `CONTRACT`s).
- **[ADR-003](adr/ADR-003.md):** Pooled recycled dialogs for Send/Publish (eliminates fire-and-forget endpoint leaks while enabling multi-group concurrency).
- **[ADR-004](adr/ADR-004.md):** Multi-worker `WAITFOR (RECEIVE TOP(N))` with dialog-pool sharding and `PartitionKey` conversation-group affinity.
- **[ADR-005](adr/ADR-005.md):** Explicit `SqlTransaction` ownership with T-SQL `SAVE TRANSACTION` savepoints for atomic consumer DB updates + safe retry/DLQ rollback isolation.
- **[ADR-006](adr/ADR-006.md):** Unified topology model driving both runtime `AutoCreate`/`ValidateOnly` and offline `servicebroker-cli script` DDL generation.
- **[ADR-007](adr/ADR-007.md):** Publish/Subscribe via `[sb].[Subscriptions]` registry + native SQL Server multicast `SEND ON CONVERSATION (@h1, @h2, @hN)`.
- **[ADR-008](adr/ADR-008.md):** Three-tier reliability: savepoint immediate retries, native `BEGIN CONVERSATION TIMER` delayed redelivery, and native Service Broker DLQ queues.
- **[ADR-009](adr/ADR-009.md):** Dedicated per-request dialogs and per-instance reply queues for Request/Response.
- **[ADR-010](adr/ADR-010.md):** External .NET `IHostedService` workers rather than SQL Server internal stored-procedure activation.
