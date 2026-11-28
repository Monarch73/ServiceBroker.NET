# 12 - Implementation Roadmap & Traceability Matrix

**Document ID:** `SPEC-12`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Incremental 12-phase implementation plan, dependency DAG, per-phase deliverables, Definition of Done, complete Requirements-to-Tests Traceability Matrix (`FR-001`–`FR-052`, `NFR-001`–`NFR-022`), and consolidated Unresolved Questions register (`OQ-01`–`OQ-09`).

---

## 1. Implementation Strategy & Dependency Graph

Implementation is divided into **12 sequential, strictly scoped phases**. Every phase builds strictly on completed earlier phases and produces a **working, buildable, automatically tested increment**. AI coding agents and developers MUST complete and verify one phase at a time before beginning the next.

```mermaid
flowchart TD
    P1["Phase 1: 5-Project Foundation, Abstractions &amp; Test Harness"]
    P2["Phase 2: SQL Service Broker Topology Provisioning (Service)"]
    P3["Phase 3: Message Protocol &amp; Core SQL Transport (Abstractions + Service)"]
    P4["Phase 4: gRPC Broker Transport, Client SDK, Consumers &amp; DI"]
    P5["Phase 5: Dialog Pooling, Concurrency, Batching &amp; Resiliency"]
    P6["Phase 6: Publish/Subscribe &amp; Multicast SEND"]
    P7["Phase 7: Request/Response &amp; Faults"]
    P8["Phase 8: Atomic Consume-and-Forward, Batches &amp; Lease Reliability"]
    P9["Phase 9: Retries, DialogTimer &amp; Poison/DLQ"]
    P10["Phase 10: Observability, Logging &amp; Health Checks"]
    P11["Phase 11: Service Management API, Monitoring WebUI &amp; TestBench (REST + MCP)"]
    P12["Phase 12: Production Readiness, Cross-DB Routing, Perf &amp; Packaging"]

    P1 --> P2
    P1 --> P3
    P2 --> P3
    P3 --> P4
    P4 --> P5
    P2 --> P6
    P5 --> P6
    P5 --> P7
    P6 --> P8
    P5 --> P8
    P8 --> P9
    P9 --> P10
    P2 --> P11
    P6 --> P11
    P9 --> P11
    P10 --> P11
    P7 --> P12
    P10 --> P12
    P11 --> P12
```

---

## 2. Detailed Phase Breakdown

### Phase 1: 5-Project Solution Foundation, Abstractions & Containerized Test Harness
- **Objectives:** Align the repository into the exact 5-project v2.0 layout (`Abstractions`, `Client`, `Service`, `TestBench`, `Tests`), enforce shared compiler/analyzer hygiene, establish core exceptions & identifier validation, scaffold container stacks, and stand up the real SQL Server test fixture.
- **Scope:**
  - `Directory.Build.props` (`net11.0`, `Nullable=enable`, `TreatWarningsAsErrors=true`, `AnalysisLevel=latest-recommended`, XML docs on NuGet packages) and `Directory.Packages.props` (Central Package Management).
  - Add `src/ServiceBroker.Net.Abstractions` to `ServiceBroker.Net.slnx`; configure project references (`Client -> Abstractions`, `Service -> Abstractions`, `TestBench -> Abstractions, Client`, `Tests -> all 4`).
  - Convert `src/ServiceBroker.Net.TestBench` from the default `stdio` console scaffold to `Microsoft.NET.Sdk.Web` (ASP.NET Core + OpenAPI + `ModelContextProtocol.AspNetCore` Streamable HTTP baseline).
  - Define base public exception hierarchy in `Abstractions`, `SqlIdentifierValidator` and `ISqlConnectionFactory` in `Service`, and MSTest `[TestCategory("Unit" | "Integration" | "E2E" | "Performance")]` + `Testcontainers.MsSql` fixture in `ServiceBroker.Net.Tests`.
  - Add initial non-root Linux `Dockerfile`s for `Service` and `TestBench`, plus `deploy/docker-compose.service.yml` (`Service` + optional `mssql` profile) and `deploy/docker-compose.testbench.yml`.
- **Requirements Covered:** `FR-052` (foundational Dockerfiles/Compose), `NFR-010` (identifier validator), `NFR-012`, `NFR-013`, `NFR-021` (container hygiene foundation).
- **Dependencies:** None.
- **Deliverables:** Building 5-project solution, passing unit smoke tests (`< 15s`), passing SQL Server Testcontainers connectivity test, and valid container build scaffold.
- **Acceptance Criteria:** `dotnet build -c Release` succeeds with 0 warnings; `Unit` category runs in `< 15s`; `Integration` fixture creates and drops an isolated SQL Server 2022 database with `is_broker_enabled = 1`; `UT-10` verifies zero `Microsoft.Data.SqlClient` references in `Abstractions` or `Client`.
- **Automated Tests:** `UT-01`, `UT-10` (dependency check), SQL Server container connectivity smoke test.
- **Definition of Done:** All 5 projects build cleanly with 0 warnings; Unit and Integration smoke tests pass green.

---

### Phase 2: SQL Service Broker Topology Provisioning & Validation (`ServiceBroker.Net.Service`)
- **Objectives:** Implement deterministic Service Broker topology modeling, platform & readiness verification, idempotent DDL provisioning (`AutoCreate`), `ValidateOnly` mode, T-SQL script generation, and schema version tracking inside `ServiceBroker.Net.Service`.
- **Scope:**
  - `ITopologyModel` representing schema (`[sb]`), v1 message types, v1 contracts, metadata tables (`SchemaVersions`, `Subscriptions`, `DialogPool`, `DelayedRetryState`), endpoint queues/services, DLQ queues/services, service bus initiator queue/service (`q_{service}_bus`), and retry queue/service (`q_retry`).
  - `TopologyScriptGenerator` (deterministic idempotent T-SQL + least-privilege `GRANT` generator).
  - `TopologyProvisioner` with `EngineEdition` allowlist (`2, 3, 4, 8`) & `is_broker_enabled = 1` check, `sp_getapplock` concurrency guard, `AutoCreate` / `ValidateOnly` / `None` modes, and `[sb].[SchemaVersions]` + `service_broker_guid` tracking.
- **Requirements Covered:** `FR-006`, `FR-007`, `FR-008`, `FR-009`, `NFR-009` (validation path), `NFR-010`, `NFR-016`, `NFR-020` (generator engine).
- **Dependencies:** Phase 1.
- **Deliverables:** Provisioner, validator, and T-SQL script generator inside `ServiceBroker.Net.Service`.
- **Acceptance Criteria:** Idempotent provisioning against empty DB; concurrent startup race passes with 0 errors; disabled broker and Azure SQL DB (`EngineEdition = 5`) fail fast; `ValidateOnly` passes under least-privilege user.
- **Automated Tests:** `UT-08` (engine boundaries), `IT-TOPO-01`, `IT-TOPO-02`, `IT-TOPO-03`, unit tests for deterministic SQL script generation.
- **Definition of Done:** All Phase 2 FRs verified by automated unit and real SQL Server integration tests.

---

### Phase 3: Message Protocol, Serialization & Core SQL Transport (`Abstractions` & `Service`)
- **Objectives:** Deliver the canonical UTF-8 JSON wire envelope, URN logical type system, and low-level transactional SQL Service Broker `SEND` and `WAITFOR (RECEIVE)` inside `ServiceBroker.Net.Service`.
- **Scope:**
  - In `Abstractions`: `[MessageType]`, `MessageEnvelope`, `DeadLetterEnvelope`, `FaultMetadata`, `IMessageSerializer`, `IMessageUpcaster`, `IMessageTypeNameFormatter`, `IEndpointNameFormatter`.
  - Shared protocol implementation: `MessageTypeRegistry`, URN convention formatter (zero CLR `AssemblyQualifiedName`), `SystemTextJsonMessageSerializer` (UTF-8 without BOM, camelCase, `JsonStringEnumConverter` per `OQ-05`, `UnmappedMemberHandling.Skip`, `MaxDepth = 64`, `MaxMessageSizeBytes = 4 MiB`).
  - In `Service`: low-level `IServiceBrokerTransport` / `SqlServiceBrokerTransport` executing `BEGIN DIALOG`, `SEND ON CONVERSATION`, `WAITFOR (RECEIVE)`, `END CONVERSATION`, and native system message handling (`EndDialog`, XXE-safe `Error` XML parsing, `DialogTimer` stub).
- **Requirements Covered:** `FR-001`, `FR-002`, `FR-003`, `FR-004`, `FR-005`, `FR-010` (SQL send), `FR-011`, `FR-012`, `FR-014` (envelope headers), `FR-032` (SQL transport tx), `NFR-001` (commit durability), `NFR-006`, `NFR-008`, `NFR-017`, `NFR-018` (size guard).
- **Dependencies:** Phase 1, Phase 2.
- **Deliverables:** Complete canonical message protocol and working low-level SQL Service Broker send/receive transport.
- **Acceptance Criteria:** Plain C# records round-trip through native Service Broker queue inside transactions; unknown/missing JSON properties evolve safely; `EndDialog` and `Error` system messages close cleanly without leaking endpoints; zero `AssemblyQualifiedName` strings on wire.
- **Automated Tests:** `UT-02`, `UT-03`, `UT-07`, `IT-COMP-01`, core SQL send/receive integration tests.
- **Definition of Done:** Full unit + integration test pass; zero `AssemblyQualifiedName` strings on wire.

---

### Phase 4: gRPC Broker Transport, Client SDK, Strongly Typed Consumers & DI (`Client` ↔ `Service`)
- **Objectives:** Deliver the complete Client–Server gRPC (HTTP/2) messaging loop and MassTransit-inspired `ServiceBroker.Net.Client` developer experience (`AddServiceBrokerClient`, `IConsumer<T>`, `ConsumeContext<T>`, filter pipeline, hosted stream workers, graceful shutdown).
- **Scope:**
  - `protos/servicebroker/v1/broker.proto` (`RegisterEndpoint`, `Send`, `ConsumeStream` with `GrantCredits`, `Deliver`, `Ack`, `Nack`, `Drain`).
  - In `Service`: `BrokerGrpcService`, `EndpointReceiveCoordinator` (credit-gated SQL `WAITFOR (RECEIVE)` holding SQL tx open until client `ACK`/`NACK` or `DeliveryLeaseTimeout`), and `InitiatorBusCleanerWorker` draining `[sb].[q_{service}_bus]`.
  - In `Client`: `AddServiceBrokerClient(...)`, `IBus`, `ISendEndpoint`, `ISendEndpointProvider`, `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `MessageDispatcher` (`AsyncServiceScope` per message), `AddConsumer<T>` / `AddConsumers` / `ConfigureEndpoints()`, `IConsumeFilter`/`ISendFilter`/`IPublishFilter`, `ServiceBrokerClientHostedService`, automatic `CorrelationId`/`CausationId` propagation, and graceful shutdown drain (`ShutdownTimeout`).
- **Requirements Covered:** `FR-010`, `FR-014`, `FR-015`, `FR-016`, `FR-017`, `FR-018`, `FR-019`, `FR-032`, `FR-045` (core gRPC), `FR-046` (core ACK/NACK & lease), `NFR-009` (zero SQL on Client), `NFR-017` (Protobuf v1), `NFR-019`.
- **Dependencies:** Phase 1, Phase 3.
- **Deliverables:** Working end-to-end Client ↔ gRPC ↔ Service ↔ SQL Server Service Broker point-to-point consumer pipeline.
- **Acceptance Criteria:** Client apps with zero SQL dependency send and consume typed records via `Service`; consumers resolve scoped DI per message; filters execute in FIFO order; shutdown drains in-flight work within `ShutdownTimeout` and cancels idle waits within `<= 2s`.
- **Automated Tests:** `UT-05`, `IT-MSG-01`, `IT-MSG-06`.
- **Definition of Done:** Full Client ↔ Service ↔ SQL Server flow verified via automated integration tests.

---

### Phase 5: Pooled Dialog Recycling, Two-Tier Concurrency, Batching & Outage Resiliency
- **Objectives:** Scale the Client–Server broker to production-grade concurrency, pooled dialog recycling, partitioned FIFO ordering, receive batching, and resilient outage recovery across both SQL and gRPC layers.
- **Scope:**
  - In `Service`: `DialogPoolManager` backed by `[sb].[DialogPool]` (`DialogPoolSize`, round-robin + `XxHash32(PartitionKey)`, graceful rotation on `MaxDialogAge` / `MaxMessagesPerDialog`, `NEW_BROKER` invalid-handle recovery, strictly zero `WITH CLEANUP`); multi-worker credit-gated SQL receive loops (`ConcurrencyLimit`); `ReceiveBatchSize` (`RECEIVE TOP (@batchSize)`); transient SQL error classification + jittered exponential backoff; SQL connection pool size startup guardrails (`NFR-018`).
  - In `Client`: gRPC stream auto-reconnect with jittered exponential backoff (`FR-024`), automatic `RegisterEndpoint` replay on reconnect, and multi-instance competing consumer distribution across `1..M` `Service` replicas and `1..K` `Client` hosts.
- **Requirements Covered:** `FR-013`, `FR-020`, `FR-021`, `FR-022`, `FR-023`, `FR-024`, `FR-045` (resilient reconnect), `NFR-002`, `NFR-003`, `NFR-004`, `NFR-005`, `NFR-007`, `NFR-008`, `NFR-018`.
- **Dependencies:** Phase 3, Phase 4.
- **Deliverables:** High-concurrency, outage-resilient Client–Server broker with bounded SQL conversation endpoints.
- **Acceptance Criteria:** Dialog recycling leaves zero leaked `DI` endpoints; `PartitionKey` enforces strict FIFO across 8 workers and multiple Service/Client instances; both `Service` (SQL outage) and `Client` (`Service` restart) recover automatically within `<= 35s`.
- **Automated Tests:** `UT-04`, `UT-08`, `IT-MSG-02`, `IT-CONC-01`, `IT-CONC-02`, `IT-CONC-03`, `IT-CONC-04`, `IT-REL-07`, `IT-REL-08`.
- **Definition of Done:** All concurrency, ordering, dialog recycling, and outage recovery tests pass deterministically.

---

### Phase 6: Publish/Subscribe & Native Multicast Fan-Out
- **Objectives:** Implement decoupled event broadcasting (`IPublishEndpoint.PublishAsync<TMessage>`) via durable subscription registration and native SQL Server multicast `SEND ON CONVERSATION (@h1, @h2, @hN)`.
- **Scope:**
  - In `Service`: `SubscriptionRegistry` upserting client-declared subscriptions into `[sb].[Subscriptions]` upon `RegisterEndpoint` with TTL caching + local invalidation; gRPC `Publish` handler; `MulticastPublishEndpoint` acquiring 1-to-1 pooled handles per subscriber and executing chunked native multicast `SEND` with transparent broken-handle refresh/retry; polymorphic `messageTypes` deduplication per endpoint.
  - In `Client`: `IPublishEndpoint.PublishAsync` and `ConsumeContext.PublishAsync` (wired to gRPC `Publish` / consume buffer).
- **Requirements Covered:** `FR-025`, `FR-026`, `FR-027`, `FR-028`.
- **Dependencies:** Phase 2, Phase 4, Phase 5.
- **Deliverables:** Complete Pub/Sub subsystem across `Client` and `Service`.
- **Acceptance Criteria:** Publishing delivers to 0, 1, or N endpoints; multicast `SEND` executes single SQL statement per chunk; broken dialog handle in fan-out recovers transparently; polymorphic dispatch deduplicates per endpoint.
- **Automated Tests:** `IT-MSG-03`, `IT-MSG-04`.
- **Definition of Done:** All Pub/Sub FRs verified with multi-endpoint Client ↔ Service ↔ SQL integration tests.

---

### Phase 7: Request/Response & Fault Propagation
- **Objectives:** Implement strongly typed RPC-style Request/Response (`IRequestClient<T>`) over dedicated per-request Service Broker dialogs with per-service-replica reply endpoints.
- **Scope:**
  - In `Service`: `ReplyEndpointManager` supporting dynamic per-replica reply queue (`AutoCreate`) AND pre-provisioned static `ReplyEndpointName` (`ValidateOnly`/`None`, `OQ-03`); gRPC `Request` RPC opening dedicated one-shot dialog with `LIFETIME` aligned to timeout; responder `ACK` response / `NACK(Fault)` forwarding + clean two-way `END CONVERSATION`.
  - In `Client`: `IRequestClient<TRequest>` supporting `GetResponseAsync<TResponse>` and `GetResponseAsync<T1, T2>`, `ConsumeContext.RespondAsync<TResponse>()`, `RequestTimeoutException`, and `RequestFaultException`.
- **Requirements Covered:** `FR-029`, `FR-030`, `FR-031`.
- **Dependencies:** Phase 4, Phase 5.
- **Deliverables:** Complete Request/Response client and responder pipeline across multiple `Service` and `Client` instances.
- **Acceptance Criteria:** Single and dual-response requests resolve cleanly across multiple concurrent `Service` and `Client` replicas; timeouts and remote consumer faults propagate cleanly without leaking open SQL dialogs.
- **Automated Tests:** `IT-MSG-05`.
- **Definition of Done:** All Request/Response integration tests (happy path, multi-response, timeout, fault, multi-replica isolation) pass.

---

### Phase 8: Atomic Consume-and-Forward, Batch Transactions & Delivery Lease Reliability
- **Objectives:** Complete the v2.0 Client–Server transactional pipeline guarantees ([ADR-011](adr/ADR-011.md)): atomic consume-and-forward (`FR-047`), atomic producer batches (`SendBatchAsync` / `PublishBatchAsync`), delivery lease heartbeats/expiration, and autonomous dialog-pool isolation.
- **Scope:**
  - In `Client`: atomic outgoing buffer on `ConsumeContext` (buffering `context.SendAsync`, `context.PublishAsync`, `context.RespondAsync` during `ConsumeAsync`, discarding on failure, transmitting inside `DeliveryAck` on success); `SendBatchAsync` / `PublishBatchAsync` client methods; automatic `DeliveryHeartbeat` background timer extending leases for active long-running consumers.
  - In `Service`: gRPC `SendBatch` and `PublishBatch` executing inside a single SQL transaction; `DeliveryAck` handler executing incoming `RECEIVE` + all piggybacked downstream `SEND`/`PUBLISH`/`RESPOND` statements in **one single ACID SQL Server transaction**; autonomous dialog pool creation wrapped in `TransactionScopeOption.Suppress` so rollbacks never corrupt `[sb].[DialogPool]`; strict `DeliveryLeaseTimeout` / `MaxDeliveryLeaseDuration` enforcement rolling back uncommitted SQL transactions cleanly on disconnect or expiry.
- **Requirements Covered:** `FR-046` (full lease/heartbeat/disconnect rollback), `FR-047`, `NFR-001`. *(Supersedes v1.0 `FR-033`–`FR-035`.)*
- **Dependencies:** Phase 4, Phase 5, Phase 6.
- **Deliverables:** End-to-end atomic messaging pipelines, batch RPCs, and delivery lease enforcement.
- **Acceptance Criteria:** Failing consumer discards all buffered downstream sends; succeeding consumer commits `RECEIVE` + downstream sends/publishes atomically; failed batch rolls back cleanly with 0 messages committed; autonomous dialog creation survives rollback; lease heartbeat sustains legitimate work while frozen client triggers clean rollback and redelivery.
- **Automated Tests:** `IT-TX-01`, `IT-TX-02`, `IT-TX-03`, `IT-TX-04`.
- **Definition of Done:** All atomic pipeline, batch rollback, autonomous pool, and lease integration tests pass.

---

### Phase 9: Retries, Native DialogTimer Delayed Redelivery, Poison Protection & DLQ
- **Objectives:** Deliver the complete four-tier error handling architecture ([ADR-008](adr/ADR-008.md)) coordinated cleanly across `Client` and `Service`.
- **Scope:**
  - In `Client`: Tier 1 immediate retry policies (`None`, `Immediate`, `Interval`, `Intervals`, `Exponential` + jitter, `Handle<T>`, `Ignore<T>`) clearing buffered downstream sends between attempts and warning on total immediate delay `> 30s`; terminal `DeliveryNack` (`DelayedRedelivery` / `DeadLetter` / `RequestFault` / `Discard`).
  - In `Service`: `SavepointTransactionManager` (`SAVE TRANSACTION sb_msg_i` / `ROLLBACK TRANSACTION sb_msg_i` + `XACT_STATE()` doomed-tx detection); Tier 2 `DelayedRetryScheduler` + `DelayedRetryWorker` (`[sb].[DelayedRetryState]` + native `BEGIN CONVERSATION TIMER` on `[sb].[q_retry]`); Tier 3 `PoisonMessageGuard` (LRU rollback tracker covering doomed SQL tx AND repeated client crashes/disconnects/lease timeouts, quarantining at `3 < 5`) + SQL error `9617` disabled-queue detection; Tier 4 `DeadLetterRouter` sending structured `DeadLetterEnvelope` to `[//servicebroker.net/services/{endpoint}/dlq]`.
- **Requirements Covered:** `FR-036`, `FR-037`, `FR-038`, `FR-039`, `NFR-001`.
- **Dependencies:** Phase 4, Phase 5, Phase 8.
- **Deliverables:** Full four-tier reliability, delayed timer, poison quarantine, and native DLQ subsystem.
- **Acceptance Criteria:** Tier 1 immediate retries discard failed downstream buffers with 0 SQL rollbacks; Tier 2 delayed retries survive both Client and Service restarts and release conversation group locks immediately; client crash-loops and doomed transactions quarantine to DLQ before disabling the queue; hard queue disablement logs Critical `EventId 5001`; `SIGKILL` crash tests recover 100% of messages.
- **Automated Tests:** `UT-06`, `IT-REL-01`, `IT-REL-02`, `IT-REL-03` (DLQ routing part), `IT-REL-04`, `IT-REL-05`, `IT-REL-06`.
- **Definition of Done:** All retry, timer, DLQ, poison, and crash-recovery tests pass.

---

### Phase 10: Observability, Structured Logging & Health Checks
- **Objectives:** Add full end-to-end OpenTelemetry tracing & metrics across `Client` and `Service`, zero-allocation `[LoggerMessage]` logging with credential/payload redaction, and ASP.NET Core / client health checks.
- **Scope:**
  - `ServiceBrokerDiagnostics` (`ActivitySource("ServiceBroker.Net")` following OTel Messaging Semantic Conventions + W3C `traceparent`/`tracestate` propagation across gRPC AND SQL Service Broker queue hops).
  - `ServiceBrokerMetrics` (`Meter("ServiceBroker.Net")` on both `Client` and `Service`).
  - Source-generated `[LoggerMessage]` definitions for `EventId 1001–5002` with strict credential/payload redaction (`NFR-011`, `NFR-015`).
  - `Service`: `/health/live` and `/health/ready` (`AddServiceBrokerHealthCheck()`) probing DB connectivity, `is_broker_enabled`, queue `is_receive_enabled`, worker liveness, and `sys.transmission_queue` errors.
  - `Client`: `AddServiceBrokerClientHealthCheck()` probing gRPC channel and consume stream liveness.
- **Requirements Covered:** `FR-040`, `FR-041`, `FR-042`, `NFR-011`, `NFR-014`, `NFR-015`.
- **Dependencies:** Phase 4, Phase 5, Phase 9.
- **Deliverables:** Full OTel instrumentation, structured logs, and HealthCheck integration across `Client` and `Service`.
- **Acceptance Criteria:** Spans link seamlessly from Producer Client -> gRPC -> Service -> SQL Queue -> Service -> gRPC -> Consumer Client; disabled log levels allocate 0 bytes; disabled queue transitions `/health/ready` to `Unhealthy`; logs/traces contain zero passwords or raw payloads by default.
- **Automated Tests:** `UT-09`, `IT-OBS-01`, `IT-REL-05` (health check assertion).
- **Definition of Done:** All observability, health check, and redaction tests pass.

---

### Phase 11: Service Management REST API, Unauthenticated Monitoring WebUI & TestBench (REST + MCP)
- **Objectives:** Deliver the operational control plane inside `ServiceBroker.Net.Service` (superseding `FR-043` CLI per [ADR-012](adr/ADR-012.md)) and the containerized `ServiceBroker.Net.TestBench` E2E & AI-Agent workbench ([ADR-013](adr/ADR-013.md)).
- **Scope:**
  - In `ServiceBroker.Net.Service`:
    - OpenAPI Management & Diagnostics REST API (`/api/v1/diagnostics/overview`, `/api/v1/topology/script`, `/api/v1/topology/validate`, `/api/v1/endpoints/{name}/dlq` peek/replay/purge, `/api/v1/subscriptions` list/delete, gated `POST /api/v1/admin/cleanup-dialogs`).
    - Embedded, unauthenticated Pipeline Monitoring & Operations WebUI (`/`) displaying live message pipeline graph, queue/DLQ depths, `is_receive_enabled`, `sys.conversation_endpoints` histogram, `sys.transmission_queue` errors, connected gRPC clients, health status, DLQ replay/purge, subscription management, and T-SQL script export—strictly metadata-only by default (`EnablePayloadInspection = false`, `NFR-011`), optional `ReadOnlyMode = true`, and separate configurable HTTP/gRPC ports.
  - In `ServiceBroker.Net.TestBench`:
    - OpenAPI E2E Orchestration REST API (`/api/testbench/sql/diagnostics`, `/api/testbench/messages/seed`, `/api/testbench/consumers/*`, guarded `/api/testbench/faults/*`).
    - Streamable HTTP MCP Server (`/mcp` via `ModelContextProtocol.AspNetCore`) exposing AI-Agent tools (`get_pipeline_overview`, `query_sql_broker_dmvs`, `peek_dlq`, `seed_test_messages`, `configure_test_consumer`, `get_captured_deliveries`, `replay_dlq`, `inject_guarded_fault`) with `NFR-022` test-database prefix guards.
  - Complete Docker Compose stacks (`deploy/docker-compose.service.yml` with optional `mssql` profile & external-SQL support; `deploy/docker-compose.testbench.yml`) and TestBench-assisted `[TestCategory("E2E")]` tests in `ServiceBroker.Net.Tests`.
- **Requirements Covered:** `FR-048`, `FR-049`, `FR-050`, `FR-051`, `FR-052`, `NFR-011` (WebUI redaction), `NFR-020`, `NFR-021`, `NFR-022`. *(Supersedes v1.0 `FR-043`.)*
- **Dependencies:** Phase 2, Phase 6, Phase 9, Phase 10.
- **Deliverables:** Working Monitoring WebUI, Management OpenAPI API, TestBench Docker container (REST + Streamable HTTP MCP), and passing containerized E2E suite.
- **Acceptance Criteria:** Exported T-SQL scripts execute idempotently twice (`IT-TOPO-04`); WebUI renders unauthenticated without exposing payloads by default; DLQ replay works transactionally; TestBench REST and MCP tools work end-to-end against Dockerized `Service` + `MSSQL`; destructive guards block non-test DBs (`UT-10`, `UT-11`).
- **Automated Tests:** `UT-10`, `UT-11`, `IT-TOPO-04`, `IT-REL-03` (API replay), `E2E-01`, `E2E-02`, `E2E-03`, `E2E-04`, `E2E-05`.
- **Definition of Done:** All Management API, WebUI, TestBench REST, and MCP E2E tests pass green in Docker.

---

### Phase 12: Production Readiness, Cross-Database Hooks, Performance Verification & Packaging
- **Objectives:** Complete remaining v2.0 edge features (TTL expiration, dialog encryption & cross-DB routing hooks), verify least-privilege & multi-version SQL compatibility, execute performance/soak suites, and finalize Docker images, NuGet packages, and operations docs.
- **Scope:**
  - Message TTL expiration enforcement (`ExpiredMessagePolicy`: `Discard` / `MoveToDeadLetter`).
  - Per-destination Service Broker routing configuration in `Service` (`EnableDialogEncryption`, `RemoteBrokerInstanceGuid`, `RelatedConversationGroupId`).
  - `[TestCategory("Performance")]` verification suite in `ServiceBroker.Net.Tests` validating `NFR-002`, `NFR-004`–`NFR-008`, `NFR-018` (micro-benchmarks + latency + throughput + scale-out + idle DMV + 100k soak).
  - Least-privilege full lifecycle integration test (`IT-SEC-01`) and SQL Server 2019 + 2022 compatibility test matrix (`IT-COMP-02`).
  - Production multi-arch Linux Dockerfiles (`Service` and `TestBench`, non-root `USER $APP_UID`), NuGet packaging metadata for `ServiceBroker.Net.Abstractions` & `ServiceBroker.Net.Client` (README, license, SourceLink, XML API docs), and DBA/Operations runbook (external SQL Server setup, internal network isolation for WebUI, least-privilege scripts).
- **Requirements Covered:** `FR-044`, `FR-052`, `NFR-002`, `NFR-004`–`NFR-009`, `NFR-016`–`NFR-018`, `NFR-021`, `NFR-022`.
- **Dependencies:** Phases 1–11.
- **Deliverables:** Release-ready NuGet packages (`Abstractions`, `Client`), production `ServiceBroker.Net.Service` Linux container image, `ServiceBroker.Net.TestBench` Linux container image, performance verification report, and DBA/Operations runbook.
- **Acceptance Criteria:** All NFR performance/soak targets met on baseline hardware; least-privilege & SQL 2019/2022 test matrices green; `>= 80%` code coverage across core assemblies; zero open P0/P1 defects.
- **Automated Tests:** `IT-SEC-01`, `IT-COMP-02`, TTL & cross-DB routing ITs, full `PERF-*` suite (`[TestCategory("Performance")]`).
- **Definition of Done:** All active FRs (`FR-001`–`FR-052`, excluding retired superseded IDs) and all 22 NFRs (`NFR-001`–`NFR-022`) verified and traced; ready for v2.0.0 release.

---

## 3. Traceability Matrix (Requirements -> Architecture -> Phases -> Tests)

### 3.1 Functional Requirements Traceability

| Req ID | Summary | Status | Primary Spec / ADR | Implementation Phase | Verification Tests |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `FR-001` | Strongly typed message contracts | Active | `SPEC-05`, `SPEC-06` | Phase 3 | `UT-02`, `IT-MSG-01` |
| `FR-002` | Stable URN message type IDs (no CLR names) | Active | `SPEC-05`, `ADR-002` | Phase 3 | `UT-02`, `IT-COMP-01` |
| `FR-003` | `System.Text.Json` default & `IMessageSerializer` | Active | `SPEC-05`, `ADR-002` | Phase 3 | `UT-03` |
| `FR-004` | Standardized JSON message envelope | Active | `SPEC-05`, `ADR-002` | Phase 3 | `UT-03`, `IT-MSG-01` |
| `FR-005` | Schema versioning & `IMessageUpcaster` | Active | `SPEC-05` | Phase 3 | `UT-03`, `IT-COMP-01` |
| `FR-006` | Verify `EngineEdition` & `is_broker_enabled = 1` | Active | `SPEC-04`, `ADR-006` | Phase 2 | `UT-08`, `IT-TOPO-03` |
| `FR-007` | Idempotent automatic topology provisioning | Active | `SPEC-04`, `ADR-006` | Phase 2 | `IT-TOPO-01`, `IT-TOPO-02` |
| `FR-008` | Provisioning modes (`AutoCreate`/`ValidateOnly`/`None`) | Active | `SPEC-04`, `ADR-006` | Phase 2 | `IT-TOPO-03`, `IT-SEC-01` |
| `FR-009` | Topology schema version tracking & migrations | Active | `SPEC-04`, `ADR-006` | Phase 2 | `IT-TOPO-01` |
| `FR-010` | Point-to-point `ISendEndpoint.SendAsync<T>` | Active | `SPEC-04`, `SPEC-06`, `ADR-011` | Phase 3, Phase 4 | `IT-MSG-01`, `E2E-02` |
| `FR-011` | Native `WAITFOR (RECEIVE)` inside `Service` | Active | `SPEC-04`, `ADR-001` | Phase 3 | `IT-MSG-01` |
| `FR-012` | Native system message handling (`EndDialog`/`Error`/`Timer`) | Active | `SPEC-04`, `SPEC-08` | Phase 3 | `UT-07`, `IT-MSG-02` |
| `FR-013` | Pooled dialog recycling (zero runtime `WITH CLEANUP`) | Active | `SPEC-04`, `ADR-003` | Phase 5 | `IT-MSG-02`, `IT-REL-08` |
| `FR-014` | Headers, `CorrelationId`, `CausationId` propagation | Active | `SPEC-05`, `SPEC-06` | Phase 3, Phase 4 | `IT-MSG-01` |
| `FR-015` | `IConsumer<TMessage>` & `ConsumeContext<TMessage>` | Active | `SPEC-06` | Phase 4 | `IT-MSG-01`, `E2E-02` |
| `FR-016` | Client DI (`AddServiceBrokerClient`) & `AsyncServiceScope` | Active | `SPEC-03`, `SPEC-06` | Phase 4 | `UT-05`, `IT-MSG-01` |
| `FR-017` | Explicit & scanned consumer registration + endpoint sync | Active | `SPEC-06`, `ADR-011` | Phase 4 | `UT-05`, `IT-MSG-01` |
| `FR-018` | Hosted workers (`Service` & `Client`) + graceful shutdown | Active | `SPEC-03`, `ADR-010` | Phase 4 | `IT-MSG-06` |
| `FR-019` | Composable filter pipeline (`IConsumeFilter`, etc.) | Active | `SPEC-03`, `SPEC-06` | Phase 4 | `UT-05` |
| `FR-020` | Configurable concurrency (`ConcurrencyLimit` credits/workers) | Active | `SPEC-09`, `ADR-004`, `ADR-011` | Phase 5 | `IT-CONC-01` |
| `FR-021` | Conversation-group `RECEIVE TOP (N)` batching | Active | `SPEC-09`, `ADR-004` | Phase 5 | `IT-CONC-04` |
| `FR-022` | Ordered partitioned delivery via `PartitionKey` | Active | `SPEC-04`, `ADR-004` | Phase 5 | `UT-04`, `IT-CONC-02` |
| `FR-023` | Multi-instance competing consumers (`Service` & `Client`) | Active | `SPEC-09`, `ADR-004`, `ADR-011` | Phase 5 | `IT-CONC-03` |
| `FR-024` | Transient SQL & gRPC broker outage recovery | Active | `SPEC-08`, `ADR-011` | Phase 5 | `UT-06`, `IT-REL-07`, `E2E-04` |
| `FR-025` | `IPublishEndpoint.PublishAsync<T>` event broadcast | Active | `SPEC-06`, `ADR-007` | Phase 6 | `IT-MSG-03`, `E2E-02` |
| `FR-026` | Durable `[sb].[Subscriptions]` registry & caching | Active | `SPEC-04`, `ADR-007` | Phase 6 | `IT-MSG-03`, `E2E-02` |
| `FR-027` | Native multicast `SEND ON CONVERSATION (@h1, @h2, @hN)` | Active | `SPEC-04`, `ADR-007` | Phase 6 | `IT-MSG-03`, `IT-MSG-04` |
| `FR-028` | Polymorphic event dispatch & deduplication | Active | `SPEC-05`, `ADR-007` | Phase 6 | `IT-MSG-03` |
| `FR-029` | `IRequestClient<T>` async request/response & timeout | Active | `SPEC-06`, `ADR-009` | Phase 7 | `IT-MSG-05`, `E2E-02` |
| `FR-030` | Dedicated request dialog & Service replica reply routing | Active | `SPEC-04`, `ADR-009` | Phase 7 | `IT-MSG-05` |
| `FR-031` | Multi-response (`Response<T1, T2>`) & fault reply | Active | `SPEC-05`, `SPEC-06` | Phase 7 | `IT-MSG-05` |
| `FR-032` | Broker-side transactional `RECEIVE` commit/rollback | Active | `SPEC-07`, `ADR-011` | Phase 3, Phase 4 | `IT-TX-03`, `IT-REL-06` |
| `FR-033` | *(Superseded)* Client-side `SqlTransaction` `SEND`/`PUBLISH` | **Superseded** | `ADR-005` -> `ADR-011` | Replaced by `FR-047` | — |
| `FR-034` | *(Superseded)* Consumer `ConsumeContext.Database` | **Superseded** | `ADR-005` -> `ADR-011` | Replaced by `FR-047` | — |
| `FR-035` | *(Superseded)* Client ambient `TransactionScope` | **Superseded** | `ADR-005` -> `ADR-011` | Retired (v2.0) | — |
| `FR-036` | Tier 1 immediate retries inside `Client` | Active | `SPEC-08`, `ADR-008` | Phase 9 | `UT-06`, `IT-REL-01` |
| `FR-037` | Tier 2 delayed redelivery via native `DialogTimer` | Active | `SPEC-08`, `ADR-008` | Phase 9 | `IT-REL-02` |
| `FR-038` | Tier 4 native Service Broker DLQ routing & headers | Active | `SPEC-08`, `ADR-008` | Phase 9 | `IT-REL-03`, `E2E-03` |
| `FR-039` | Tier 3 `PoisonMessageGuard` & disabled-queue detection | Active | `SPEC-08`, `ADR-008` | Phase 9 | `IT-REL-04`, `IT-REL-05`, `E2E-04` |
| `FR-040` | OpenTelemetry tracing & metrics (`Client` + `Service`) | Active | `SPEC-03`, `SPEC-02` | Phase 10 | `UT-09`, `IT-OBS-01` |
| `FR-041` | Structured `[LoggerMessage]` logging & redaction | Active | `SPEC-08`, `SPEC-10` | Phase 10 | `UT-09` |
| `FR-042` | `Service` (`/health/*`) & `Client` health checks | Active | `SPEC-03`, `SPEC-08` | Phase 10 | `IT-REL-05`, `E2E-01`, `E2E-04` |
| `FR-043` | *(Superseded)* Standalone CLI (`servicebroker-cli`) | **Superseded** | `ADR-012` | Replaced by `FR-048`, `FR-049`, `FR-051` | — |
| `FR-044` | Message TTL expiration & cross-DB / encryption routing hooks | Active | `SPEC-05`, `SPEC-10` | Phase 12 | Phase 12 TTL & Routing ITs |
| `FR-045` | gRPC (HTTP/2) Client–Server transport & endpoint registration | Active | `SPEC-05`, `ADR-011` | Phase 4, Phase 5 | `UT-10`, `IT-MSG-01`, `E2E-02` |
| `FR-046` | Broker-held transactional `RECEIVE`, streaming `ACK`/`NACK` & leases | Active | `SPEC-07`, `ADR-011` | Phase 4, Phase 8 | `UT-06`, `IT-TX-04`, `IT-REL-06` |
| `FR-047` | Atomic consume-and-forward & `SendBatch`/`PublishBatch` | Active | `SPEC-06`, `SPEC-07`, `ADR-011` | Phase 8 | `UT-05`, `IT-TX-01`, `IT-TX-03` |
| `FR-048` | Unauthenticated Monitoring & Operations WebUI in `Service` | Active | `SPEC-03`, `SPEC-06`, `ADR-012` | Phase 11 | `UT-09`, `E2E-01`, `E2E-03` |
| `FR-049` | Service Management & Diagnostics HTTP REST/OpenAPI API | Active | `SPEC-06`, `ADR-012` | Phase 11 | `UT-11`, `IT-TOPO-04`, `IT-REL-03`, `E2E-03` |
| `FR-050` | `ServiceBroker.Net.TestBench` E2E Orchestration REST API | Active | `SPEC-06`, `SPEC-11`, `ADR-013` | Phase 11 | `UT-10`, `E2E-02`, `E2E-04` |
| `FR-051` | `ServiceBroker.Net.TestBench` MCP Server (Streamable HTTP `/mcp`) | Active | `SPEC-06`, `SPEC-11`, `ADR-013` | Phase 11 | `E2E-05` |
| `FR-052` | Containerized Deployment Stacks (`Service` + optional SQL; `TestBench`) | Active | `SPEC-03`, `ADR-013` | Phase 1, 11, 12 | `E2E-01` |

### 3.2 Non-Functional Requirements Traceability

| Req ID | Category | Target | Phase(s) | Verification |
| :--- | :--- | :--- | :--- | :--- |
| `NFR-001` | Reliability | 0% committed message loss on `Client` or `Service` crash | P3, P4, P5, P8, P9 | `IT-REL-06` |
| `NFR-002` | Reliability | Bounded `sys.conversation_endpoints` per `Service` replica | P5, P12 | `IT-MSG-02`, Phase 12 Soak |
| `NFR-003` | Reliability | Auto-recovery `<= 35s` post SQL or `Service` outage | P5, P11 | `IT-REL-07`, `E2E-04` |
| `NFR-004` | Performance | E2E `p50 <= 20ms`, `p99 <= 75ms`; SQL hop `p50 <= 15ms`, `p99 <= 50ms` | P3, P4, P5, P12 | `PERF-*` (`[TestCategory("Performance")]`) |
| `NFR-005` | Performance | `>= 500 msg/s` (batch=1), `>= 2,000 msg/s` (batch=10) | P5, P12 | `PERF-*` |
| `NFR-006` | Performance | `< 0.5ms` & `< 8 KB` alloc framework overhead per hop | P3, P4, P12 | `PERF-*` (`MemoryDiagnoser`) |
| `NFR-007` | Scalability | `>= 2.5x` throughput at 4 consumer hosts (10ms handler) | P5, P12 | Multi-host `PERF-*` |
| `NFR-008` | Scalability | Idle `< 0.5%` SQL CPU, `<= 1.6` RT/s (8 workers), `0` RT/s (0 clients) | P3, P5, P12 | Idle DMV `PERF-*` |
| `NFR-009` | Security | Zero SQL credentials on `Client`; zero DDL on `Service` (`ValidateOnly`/`None`) | P2, P4, P10, P12 | `UT-10`, `IT-SEC-01` |
| `NFR-010` | Security | Parameterized values & allowlist identifier escaping | P1, P2, P3, P12 | `UT-01`, `UT-07` |
| `NFR-011` | Security | Zero leaked credentials or payloads in logs, traces, API & WebUI by default | P10, P11, P12 | `UT-08`, `UT-09`, `E2E-03` |
| `NFR-012` | Maintainability | Nullable, warnings-as-errors, analyzers, XML docs | P1 (all) | CI `dotnet build -c Release` |
| `NFR-013` | Maintainability | `TestCategory=Unit` `< 15s`, `>= 80%` core coverage | P1 (all) | CI test & coverage gate |
| `NFR-014` | Observability | OTel Messaging Semantic Conventions & W3C trace across gRPC + SQL | P10 | `UT-09`, `IT-OBS-01` |
| `NFR-015` | Observability | Zero-alloc `[LoggerMessage]` on hot paths | P10 | Analyzer / review gate |
| `NFR-016` | Compatibility | SQL Server 2019, 2022, 2025, Azure SQL MI (reject `EngineEdition = 5`) | P2, P12 | `UT-08`, `IT-COMP-02` |
| `NFR-017` | Compatibility | Additive `v1.x` JSON envelope & Protobuf backward compatibility | P3, P4, P12 | `IT-COMP-01` |
| `NFR-018` | Resources | `Service` pool size checks, 1 conn/worker, `4 MiB` max payload | P3, P4, P5, P12 | `UT-03`, `UT-08`, Soak |
| `NFR-019` | Operations | Idle stop `<= 2s`, drain within `ShutdownTimeout` (`Client` & `Service`) | P4 | `IT-MSG-06` |
| `NFR-020` | Operations | Idempotent credential-free T-SQL scripts via Management API / WebUI | P2, P11 | `IT-TOPO-04` |
| `NFR-021` | Containers | Non-root `.NET 11` Linux images, `/health/*`, separate ports, external SQL parity | P1, P11, P12 | `E2E-01` |
| `NFR-022` | Isolation | Zero `TestBench` coupling in production images; guarded destructive SQL ops | P11, P12 | `UT-10`, `E2E-04` |

---

## 4. Consolidated Unresolved Questions Register

The following open decisions are tracked prior to the phase where each applies. Implementing agents MUST NOT silently deviate from the stated recommendations without maintainer approval and an ADR update:

| ID | Topic | Spec Reference | Options | Recommended Default | Decision Needed Before |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `OQ-01` | Open-source license | `SPEC-00` | MIT vs. Apache-2.0 | **Resolved (Phase 1): MIT** (`LICENSE` added) | Closed |
| `OQ-02` | NuGet package ID casing | `SPEC-00` | `ServiceBroker.Net.Client` / `.Abstractions` vs. `.NET.*` | **Resolved (Phase 1): `ServiceBroker.Net.Client` & `ServiceBroker.Net.Abstractions`** | Closed |
| `OQ-03` | `Service` reply queue provisioning in least-privilege mode | `SPEC-04`, `SPEC-10`, `ADR-009` | Dynamic per-replica queue vs. static pre-provisioned `ReplyEndpointName` | **Resolved (Phase 7): Dual-mode supported** (dynamic per-replica queue in `AutoCreate`, pre-provisioned static `ReplyEndpointName` with zero DDL in `ValidateOnly`/`None`) | Closed |
| `OQ-04` | Local target qualifier for `DelayedRetry` dialogs | `SPEC-04`, `ADR-008` | `'CURRENT DATABASE'` vs. explicit `service_broker_guid` | **Resolved (Phase 9): `'CURRENT DATABASE'`** (`DelayedRetryScheduler`) | Closed |
| `OQ-05` | Default JSON enum serialization | `SPEC-05` | Numeric integers vs. `JsonStringEnumConverter` | **Resolved (Phase 3): `JsonStringEnumConverter` (camelCase)** | Closed |
| `OQ-06` | Built-in payload compression (GZip/Brotli) | `SPEC-05` | Include in v2.0 vs. defer to v2.1 (`IMessageSerializer` / gRPC gzip) | **Resolved (Phase 3): Deferred to v2.1** | Closed |
| `OQ-07` | *(Closed)* EF Core SQL enlistment helper package | `ADR-011` | N/A — client-side SQL enlistment superseded in v2.0 | **Closed (Superseded by `ADR-011`)** | Closed |
| `OQ-08` | Embedded Monitoring WebUI rendering stack inside `ServiceBroker.Net.Service` | `SPEC-03`, `ADR-012` | Lightweight embedded static HTML/CSS/JS SPA (no Node build step) calling `/api/v1/...` vs. ASP.NET Core Blazor Interactive SSR | **Resolved (Phase 11): Embedded static HTML/CSS/JS SPA** served directly by ASP.NET Core over `/api/v1/...` (zero Node toolchain, clean container builds, minimal memory footprint) | Closed |
| `OQ-09` | Default gRPC HTTP/2 transport security in Docker Compose stacks | `SPEC-10`, `ADR-011` | Cleartext HTTP/2 (`h2c`) default for internal/Compose networks + TLS/mTLS opt-in vs. mandatory TLS certs out-of-the-box | **Resolved (Phase 4): Cleartext HTTP/2 (`h2c`) default for local/internal networks + TLS/mTLS via `ConfigureGrpcChannel`** | Closed |
