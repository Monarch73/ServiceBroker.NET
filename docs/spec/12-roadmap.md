# 12 - Implementation Roadmap

**Document ID:** `SPEC-12`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Incremental 12-phase implementation plan, dependency DAG, per-phase deliverables, Definition of Done, complete Requirements-to-Tests Traceability Matrix, and consolidated Unresolved Questions register.

---

## 1. Implementation Strategy & Dependency Graph

Implementation is divided into **12 sequential, strictly scoped phases**. Every phase builds strictly on completed earlier phases and produces a **working, buildable, automatically tested increment**. AI coding agents and developers MUST complete and verify one phase at a time before beginning the next.

```mermaid
flowchart TD
    P1["Phase 1: Solution Foundation &amp; Abstractions"]
    P2["Phase 2: Service Broker Topology Provisioning"]
    P3["Phase 3: Message Protocol &amp; Basic Send/Receive"]
    P4["Phase 4: Strongly Typed Consumers &amp; DI"]
    P5["Phase 5: Dialog Pooling, Concurrency &amp; Resiliency"]
    P6["Phase 6: Publish/Subscribe &amp; Multicast SEND"]
    P7["Phase 7: Request/Response &amp; Faults"]
    P8["Phase 8: Application Transaction Integration"]
    P9["Phase 9: Retries, DialogTimer &amp; Poison/DLQ"]
    P10["Phase 10: Observability, Logging &amp; Health Checks"]
    P11["Phase 11: CLI Tooling &amp; Operations"]
    P12["Phase 12: Production Readiness, Benchmarks &amp; Docs"]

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
    P7 --> P12
    P10 --> P12
    P11 --> P12
```

---

## 2. Detailed Phase Breakdown

### Phase 1: Solution Foundation & Infrastructure
- **Objectives:** Establish clean multi-project solution structure, shared build/analyzer rules, exception hierarchy, core abstractions, and SQL Server Testcontainers harness.
- **Scope:**
  - `Directory.Build.props` (`net10.0`, `Nullable=enable`, `TreatWarningsAsErrors=true`, `AnalysisLevel=latest-recommended`, XML docs) and `Directory.Packages.props` (Central Package Management).
  - Create `ServiceBroker.Net.Abstractions`, refine `ServiceBroker.Net`, `ServiceBroker.Net.Tests`, and add `ServiceBroker.Net.IntegrationTests` to `ServiceBroker.Net.slnx`.
  - Define base public exception hierarchy, identifier validator (`SqlIdentifierValidator`), `ISqlConnectionFactory`, and SQL Server Testcontainers test fixture.
- **Requirements Covered:** `NFR-010` (identifier validator), `NFR-012`, `NFR-013`.
- **Dependencies:** None.
- **Deliverables:** Building solution, passing smoke unit test + Testcontainers SQL Server connectivity test.
- **Acceptance Criteria:** `dotnet build -c Release` succeeds with 0 warnings; integration fixture creates and drops an isolated SQL Server 2022 database with `is_broker_enabled = 1`.
- **Automated Tests:** `UT-01`, smoke SQL Server container test.
- **Definition of Done:** All projects build cleanly; CI test runner executes both unit and integration projects green.

---

### Phase 2: Service Broker Topology Provisioning & Validation
- **Objectives:** Implement deterministic Service Broker topology modeling, readiness verification, idempotent DDL provisioning (`AutoCreate`), `ValidateOnly` mode, and schema version tracking.
- **Scope:**
  - `ITopologyModel` representing schema (`[sb]`), v1 message types, v1 contracts, metadata tables (`SchemaVersions`, `Subscriptions`, `DialogPool`, `DelayedRetryState`), endpoint queues/services, DLQ queues/services, initiator bus queue/service, and retry queue/service.
  - `TopologyScriptGenerator` (deterministic idempotent T-SQL).
  - `TopologyProvisioner` with `is_broker_enabled` check, unsupported engine check, `sp_getapplock` concurrency guard, `AutoCreate` / `ValidateOnly` / `None` modes, and `[sb].[SchemaVersions]` tracking.
- **Requirements Covered:** `FR-006`, `FR-007`, `FR-008`, `FR-009`, `NFR-009` (validation path), `NFR-010`, `NFR-016`.
- **Dependencies:** Phase 1.
- **Deliverables:** Provisioner, validator, and T-SQL script generator.
- **Acceptance Criteria:** Idempotent provisioning against empty DB; concurrent startup race passes with 0 errors; disabled broker fails fast with remediation message; `ValidateOnly` passes under least-privilege user.
- **Automated Tests:** `IT-TOPO-01`, `IT-TOPO-02`, `IT-TOPO-03`, unit tests for SQL generation.
- **Definition of Done:** All Phase 2 FRs verified by automated SQL Server integration tests.

---

### Phase 3: Message Protocol, Serialization & Basic Send/Receive Transport
- **Objectives:** Deliver a working end-to-end wire protocol and low-level transactional point-to-point `SEND` and `WAITFOR (RECEIVE)` over native Service Broker.
- **Scope:**
  - `[MessageType]` attribute, `MessageTypeRegistry`, URN convention formatter (forbidding CLR names).
  - `MessageEnvelope` model, `IMessageSerializer`, `SystemTextJsonMessageSerializer` (UTF-8, camelCase, `UnmappedMemberHandling.Skip`, `MaxMessageSizeBytes`), `IMessageUpcaster` pipeline.
  - Low-level `IServiceBrokerTransport` / `SqlServiceBrokerTransport` executing `BEGIN DIALOG`, `SEND ON CONVERSATION`, `WAITFOR (RECEIVE)`, `END CONVERSATION`, and native system message handling (`EndDialog`, `Error` XML parsing with XXE protection, `DialogTimer` stub).
  - Basic `ISendEndpoint` and transactional `RECEIVE` proof-of-concept.
- **Requirements Covered:** `FR-001`, `FR-002`, `FR-003`, `FR-004`, `FR-005`, `FR-010`, `FR-011`, `FR-012`, `FR-014` (headers), `FR-032` (transport tx), `NFR-001` (commit durability), `NFR-006`, `NFR-008`, `NFR-017`, `NFR-018` (size guard).
- **Dependencies:** Phase 1, Phase 2.
- **Deliverables:** Working typed send/receive over real SQL Server Service Broker queues.
- **Acceptance Criteria:** Plain C# records round-trip through native Service Broker queue inside transactions; unknown/missing JSON properties evolve safely; `EndDialog` and `Error` system messages are handled without leaking endpoints.
- **Automated Tests:** `UT-02`, `UT-03`, `UT-07`, `IT-MSG-01` (transport send/receive subset), `IT-COMP-01`.
- **Definition of Done:** Full unit + integration test pass; zero `AssemblyQualifiedName` strings on wire.

---

### Phase 4: Strongly Typed Consumers, Pipeline & Dependency Injection
- **Objectives:** Deliver the MassTransit-inspired developer experience: `AddServiceBroker`, `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, filter pipeline, and `IHostedService` background worker with graceful shutdown.
- **Scope:**
  - `AddServiceBroker(Action<IServiceBrokerConfigurator>)` DI registration and options validation.
  - `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `MessageDispatcher` creating an `AsyncServiceScope` per message.
  - Explicit registration (`AddConsumer<T>`) + assembly scanning (`AddConsumers`) + `ReceiveEndpoint` / `ConfigureEndpoints()` conventions.
  - `IConsumeFilter`, `ISendFilter`, `IPublishFilter` composable pipeline.
  - `ServiceBrokerHostedService` + single-worker `ReceiveEndpointWorker` + graceful shutdown drain (`ShutdownTimeout`) + bus initiator `EndDialog`/`Error` cleaner loop.
  - Automatic `CorrelationId` / `CausationId` propagation on downstream sends from `ConsumeContext`.
- **Requirements Covered:** `FR-014` (propagation), `FR-015`, `FR-016`, `FR-017`, `FR-018`, `FR-019`, `FR-032` (consumer tx), `NFR-019`.
- **Dependencies:** Phase 1, Phase 3.
- **Deliverables:** Full DI-integrated consumer host runnable in any `.NET 10` Generic Host / ASP.NET Core app.
- **Acceptance Criteria:** Consumers resolve scoped dependencies per message; filters execute in order; host shutdown drains in-flight messages cleanly within `ShutdownTimeout` and cancels idle `WAITFOR` within 2s.
- **Automated Tests:** `UT-05`, `IT-MSG-01`, `IT-MSG-06`.
- **Definition of Done:** End-to-end sample flow (Send -> Hosted Consumer -> Downstream Send) verified via automated integration tests.

---

### Phase 5: Pooled Dialog Recycling, Concurrent Processing & Connection Resiliency
- **Objectives:** Scale from single-worker/basic dialogs to production-grade concurrency, pooled dialog recycling, partitioned ordering, batching, and outage resiliency.
- **Scope:**
  - `DialogPoolManager` backed by `[sb].[DialogPool]` (`DialogPoolSize`, round-robin + `XxHash32(PartitionKey)` slot mapping, graceful rotation on `MaxDialogAge` / `MaxMessagesPerDialog`, `NEW_BROKER` invalid-handle recovery, strictly zero `WITH CLEANUP`).
  - `ConcurrencyLimit` multi-worker loops per receive endpoint.
  - `ReceiveBatchSize` (`RECEIVE TOP (@batchSize)` per conversation group).
  - Multi-instance competing consumer validation.
  - Transient SQL error classification + jittered exponential backoff outage recovery + connection pool size guardrails.
- **Requirements Covered:** `FR-013`, `FR-020`, `FR-021`, `FR-022`, `FR-023`, `FR-024`, `NFR-002`, `NFR-003`, `NFR-004`, `NFR-005`, `NFR-007`, `NFR-008`, `NFR-018`.
- **Dependencies:** Phase 3, Phase 4.
- **Deliverables:** High-concurrency, outage-resilient transport with bounded conversation endpoints.
- **Acceptance Criteria:** 10k-message dialog recycling leaves zero leaked `DI` endpoints; `PartitionKey` enforces strict FIFO across 8 workers and 2 instances; workers recover automatically after simulated SQL disconnect.
- **Automated Tests:** `UT-04`, `UT-08`, `IT-MSG-02`, `IT-CONC-01`, `IT-CONC-02`, `IT-CONC-03`, `IT-CONC-04`, `IT-REL-07`, `IT-REL-08`.
- **Definition of Done:** All concurrency, ordering, recycling, and outage recovery integration tests pass deterministically.

---

### Phase 6: Publish/Subscribe & Native Multicast Fan-Out
- **Objectives:** Implement event broadcasting (`IPublishEndpoint.PublishAsync<TMessage>`) using durable subscription registration and native SQL Server multicast `SEND ON CONVERSATION (@h1, @h2, @hN)`.
- **Scope:**
  - `SubscriptionRegistry` upserting configured consumer endpoints into `[sb].[Subscriptions]` at startup and caching lookups with TTL/refresh.
  - `MulticastPublishEndpoint` acquiring pooled dialog handles per subscriber and issuing chunked native multicast `SEND` with automatic broken-handle refresh/retry.
  - Polymorphic message type publication (`messageTypes` array) with deduplication when one endpoint subscribes to both derived and base contracts.
- **Requirements Covered:** `FR-025`, `FR-026`, `FR-027`, `FR-028`.
- **Dependencies:** Phase 2, Phase 4, Phase 5.
- **Deliverables:** Complete Pub/Sub subsystem integrated into `IBus`, `IPublishEndpoint`, and `ConsumeContext`.
- **Acceptance Criteria:** Publishing delivers to 0, 1, or N endpoints; multicast `SEND` executes single statement for N subscribers; broken dialog handle in fan-out recovers transparently; polymorphic dispatch deduplicates per endpoint.
- **Automated Tests:** `IT-MSG-03`, `IT-MSG-04`.
- **Definition of Done:** All Pub/Sub FRs verified with multi-endpoint integration tests.

---

### Phase 7: Request/Response & Fault Propagation
- **Objectives:** Implement strongly typed RPC-style Request/Response (`IRequestClient<T>`) over dedicated per-request Service Broker dialogs with per-instance reply queues.
- **Scope:**
  - `ReplyEndpointManager` (supports dynamic per-instance reply queue in `AutoCreate` mode AND pre-provisioned static `ReplyEndpointName` for least-privilege mode).
  - `RequestClient<TRequest>` supporting `GetResponseAsync<TResponse>` and `GetResponseAsync<T1, T2>`, `LIFETIME` aligned to timeout, cancellation handling, and `RequestTimeoutException`.
  - `ConsumeContext.RespondAsync<TResponse>()` replying on exact `conversation_handle` and ending target dialog cleanly.
  - Structured fault reply (`RequestFaultException`) when responder fails terminally.
- **Requirements Covered:** `FR-029`, `FR-030`, `FR-031`.
- **Dependencies:** Phase 4, Phase 5.
- **Deliverables:** Complete Request/Response client and responder pipeline.
- **Acceptance Criteria:** Single and dual-response requests resolve cleanly across multiple concurrent host instances; timeouts and faults behave accurately without leaking open dialogs.
- **Automated Tests:** `IT-MSG-05`.
- **Definition of Done:** All Request/Response integration tests (happy path, multi-response, timeout, fault, multi-instance isolation) pass.

---

### Phase 8: Application Transaction Integration
- **Objectives:** Expose Service Broker's crown-jewel capability: zero-dual-write atomic commits spanning application SQL Server tables and messaging (`SEND`/`PUBLISH`/`RECEIVE`).
- **Scope:**
  - `ITransactionalBus` & `ITransactionalBusScope` (`UseTransaction(DbConnection, DbTransaction)`).
  - Autonomous dialog pool creation isolation (`TransactionScopeOption.Suppress` + separate connection) so caller rollback never corrupts cached dialog handles.
  - `ConsumeContext.Database` (`Connection` + `Transaction`) and scoped `IPublishEndpoint`/`ISendEndpointProvider` auto-enlistment inside consumers.
  - Ambient `TransactionScope` local compatibility without MSDTC escalation.
- **Requirements Covered:** `FR-033`, `FR-034`, `FR-035`.
- **Dependencies:** Phase 3, Phase 4, Phase 5, Phase 6.
- **Deliverables:** First-class transactional bus and consumer DB transaction context.
- **Acceptance Criteria:** Rolling back caller SQL tx rolls back both table writes and Service Broker messages; consumer DB updates + downstream publishes commit or roll back atomically with `RECEIVE`; `TransactionScope` succeeds on Linux SQL Server without MSDTC.
- **Automated Tests:** `IT-TX-01`, `IT-TX-02`, `IT-TX-03`, `IT-TX-04`.
- **Definition of Done:** All atomicity and rollback integration tests pass.

---

### Phase 9: Retries, Native DialogTimer Delayed Redelivery, Poison Protection & DLQ
- **Objectives:** Deliver production-grade 4-tier error handling using SQL savepoints, native `BEGIN CONVERSATION TIMER`, `PoisonMessageGuard`, and native Service Broker Dead-Letter Queues.
- **Scope:**
  - `SavepointTransactionManager` (`SAVE TRANSACTION` / `ROLLBACK TRANSACTION <savepoint>` with `XACT_STATE()` doomed-transaction detection).
  - Immediate retry policies (`None`, `Immediate`, `Interval`, `Intervals`, `Exponential` + jitter, `Handle<T>`, `Ignore<T>`).
  - `DelayedRetryScheduler` + `DelayedRetryWorker` (`[sb].[DelayedRetryState]` + native `BEGIN CONVERSATION TIMER` on `[sb].[q_retry]`).
  - `DeadLetterRouter` sending structured DLQ envelopes to `[//servicebroker.net/services/{endpoint}/dlq]` on exhausted retries, deserialization faults, unhandled messages, or poison quarantine.
  - `PoisonMessageGuard` (LRU rollback tracker quarantining at `< 5` rollbacks) + SQL error `9617` disabled-queue detection.
- **Requirements Covered:** `FR-036`, `FR-037`, `FR-038`, `FR-039`, `NFR-001`.
- **Dependencies:** Phase 4, Phase 5, Phase 8.
- **Deliverables:** Full reliability and DLQ subsystem.
- **Acceptance Criteria:** Savepoints undo partial consumer DB writes on retries and DLQ transfers; delayed retries survive host restart and do not block conversation groups; doomed transactions quarantine before disabling the queue; hard queue disablement logs Critical alert; `SIGKILL` crash test recovers 100% of messages.
- **Automated Tests:** `UT-06`, `IT-REL-01`, `IT-REL-02`, `IT-REL-03` (DLQ routing part), `IT-REL-04`, `IT-REL-05`, `IT-REL-06`.
- **Definition of Done:** All retry, timer, DLQ, poison, and crash-recovery tests pass.

---

### Phase 10: Observability, Structured Logging & Health Checks
- **Objectives:** Add full OpenTelemetry tracing & metrics, zero-allocation structured logging with PII/credential redaction, and ASP.NET Core health checks.
- **Scope:**
  - `ServiceBrokerDiagnostics` (`ActivitySource("ServiceBroker.Net")` with OTel Messaging Semantic Conventions + W3C `traceparent`/`tracestate` propagation across queues).
  - `ServiceBrokerMetrics` (`Meter("ServiceBroker.Net")`: counters for sent/published/received/consumed/retried/dlq/dialog-errors, histograms for consume duration, up-down counters for active workers).
  - High-performance `[LoggerMessage]` source-generated logging for all lifecycle `EventId`s (`1001–5002`) with strict payload/secret redaction.
  - `ServiceBrokerHealthCheck` + `AddServiceBrokerHealthCheck()` checking DB reachability, `is_broker_enabled`, queue `is_receive_enabled`, worker liveness, and `sys.transmission_queue` errors.
- **Requirements Covered:** `FR-040`, `FR-041`, `FR-042`, `NFR-011`, `NFR-014`, `NFR-015`.
- **Dependencies:** Phase 4, Phase 5, Phase 9.
- **Deliverables:** OTel instrumentation, structured logs, and HealthCheck integration.
- **Acceptance Criteria:** Spans link across SQL Service Broker queue hops; disabled log levels allocate 0 bytes; disabled queue transitions health check to `Unhealthy`; logs/traces contain zero passwords or raw payloads by default.
- **Automated Tests:** `UT-09`, `IT-OBS-01`, `IT-REL-05` (health check assertion).
- **Definition of Done:** All observability and redaction tests pass.

---

### Phase 11: CLI Tooling & Operational Management (`servicebroker-cli`)
- **Objectives:** Provide DBA and SRE operational tooling for offline script generation, live diagnostics, DLQ inspection/replay, and administrative dialog cleanup.
- **Scope:**
  - New `src/ServiceBroker.Net.Cli` (`dotnet tool` packaging).
  - Commands:
    - `script` — Generates deterministic, idempotent T-SQL topology + optional `--grant-role` least-privilege scripts from configuration or assembly scan.
    - `validate` — Runs live `ValidateOnly` topology audit.
    - `inspect` — Prints queue depths, `is_receive_enabled`, `sys.conversation_endpoints` state histogram, and `sys.transmission_queue` errors.
    - `dlq peek` / `dlq replay` / `dlq purge` — Transactional DLQ management.
    - `subscriptions list` / `subscriptions remove` — Inspect or permanently retire obsolete rows in `[sb].[Subscriptions]`.
    - `cleanup-dialogs --force --older-than <duration>` — Explicit administrative `END CONVERSATION WITH CLEANUP` for orphaned dialogs (with confirmation gate).
- **Requirements Covered:** `FR-043`, `NFR-020`.
- **Dependencies:** Phase 2, Phase 6, Phase 9.
- **Deliverables:** Packable `ServiceBroker.Net.Cli` tool and CLI integration tests.
- **Acceptance Criteria:** Generated scripts execute idempotently twice; DLQ replay restores messages cleanly; `inspect` surfaces live catalog stats accurately.
- **Automated Tests:** `IT-TOPO-04`, `IT-REL-03` (CLI replay), CLI unit tests.
- **Definition of Done:** CLI tool packs cleanly (`dotnet pack`) and all CLI integration tests pass.

---

### Phase 12: Production Readiness, Cross-Database Hooks, Benchmarks & Documentation
- **Objectives:** Complete remaining v1.0 edge features (TTL expiration, dialog encryption / cross-DB routing hooks), validate least-privilege & multi-version SQL compatibility, execute performance/soak benchmarks, and publish user documentation.
- **Scope:**
  - Message TTL expiration enforcement (`ExpiredMessagePolicy`: `Discard` / `MoveToDeadLetter`).
  - Per-destination routing configuration (`EnableDialogEncryption`, `RemoteBrokerInstanceGuid`, custom `RelatedConversationGroup`).
  - `src/ServiceBroker.Net.Benchmarks` verifying `NFR-002`, `NFR-004`–`NFR-008`, `NFR-018`.
  - Least-privilege full lifecycle integration test (`IT-SEC-01`) and SQL Server 2019 + 2022 compatibility test matrix (`IT-COMP-02`).
  - NuGet packaging metadata (README, license, symbols/SourceLink, API docs) and operational DBA runbook.
- **Requirements Covered:** `FR-044`, `NFR-002`, `NFR-004`, `NFR-005`, `NFR-006`, `NFR-007`, `NFR-008`, `NFR-009`, `NFR-016`, `NFR-017`, `NFR-018`.
- **Dependencies:** Phases 1–11.
- **Deliverables:** Release-ready NuGet packages, benchmark report, DBA runbook, and quickstart samples.
- **Acceptance Criteria:** All NFR benchmark targets met on baseline hardware; least-privilege & SQL 2019/2022 test matrices green; `>= 80%` code coverage across core assemblies.
- **Automated Tests:** `IT-SEC-01`, `IT-COMP-02`, TTL integration tests, full BenchmarkDotNet + 100k soak suite.
- **Definition of Done:** All 44 FRs and 20 NFRs verified and traced; zero open P0/P1 defects; ready for v1.0.0 release.

---

## 3. Traceability Matrix (Requirements -> Architecture -> Phases -> Tests)

### 3.1 Functional Requirements Traceability

| Req ID | Summary | Primary Spec / ADR | Implementation Phase | Verification Tests |
| :--- | :--- | :--- | :--- | :--- |
| `FR-001` | Strongly typed message contracts | `SPEC-05`, `SPEC-06` | Phase 3 | `UT-02`, `IT-MSG-01` |
| `FR-002` | Stable URN message type IDs (no CLR names) | `SPEC-05`, `ADR-002` | Phase 3 | `UT-02`, `IT-COMP-01` |
| `FR-003` | `System.Text.Json` default & `IMessageSerializer` | `SPEC-05`, `ADR-002` | Phase 3 | `UT-03` |
| `FR-004` | Standardized JSON message envelope | `SPEC-05`, `ADR-002` | Phase 3 | `UT-03`, `IT-MSG-01` |
| `FR-005` | Schema versioning & `IMessageUpcaster` | `SPEC-05` | Phase 3 | `UT-03`, `IT-COMP-01` |
| `FR-006` | Verify `is_broker_enabled = 1` & engine support | `SPEC-04`, `ADR-006` | Phase 2 | `IT-TOPO-03` |
| `FR-007` | Idempotent automatic topology provisioning | `SPEC-04`, `ADR-006` | Phase 2 | `IT-TOPO-01`, `IT-TOPO-02` |
| `FR-008` | Provisioning modes (`AutoCreate`/`ValidateOnly`/`None`) | `SPEC-04`, `ADR-006` | Phase 2 | `IT-TOPO-03`, `IT-SEC-01` |
| `FR-009` | Topology schema version tracking & migrations | `SPEC-04`, `ADR-006` | Phase 2 | `IT-TOPO-01` |
| `FR-010` | Point-to-point `ISendEndpoint.SendAsync<T>` | `SPEC-04`, `SPEC-06` | Phase 3 | `IT-MSG-01` |
| `FR-011` | Native `WAITFOR (RECEIVE)` (no table polling) | `SPEC-04`, `ADR-001` | Phase 3 | `IT-MSG-01` |
| `FR-012` | Native system message handling (`EndDialog`/`Error`/`Timer`) | `SPEC-04`, `SPEC-08` | Phase 3 | `UT-07`, `IT-MSG-02` |
| `FR-013` | Pooled dialog recycling (zero `WITH CLEANUP`) | `SPEC-04`, `ADR-003` | Phase 5 | `IT-MSG-02`, `IT-REL-08` |
| `FR-014` | Headers, `CorrelationId`, `CausationId` propagation | `SPEC-05`, `SPEC-06` | Phase 3, Phase 4 | `IT-MSG-01` |
| `FR-015` | `IConsumer<TMessage>` & `ConsumeContext<TMessage>` | `SPEC-06` | Phase 4 | `IT-MSG-01` |
| `FR-016` | DI integration & per-message `AsyncServiceScope` | `SPEC-03`, `SPEC-06` | Phase 4 | `UT-05`, `IT-MSG-01` |
| `FR-017` | Explicit & assembly-scanned consumer registration | `SPEC-06` | Phase 4 | `UT-05`, `IT-MSG-01` |
| `FR-018` | `IHostedService` workers & graceful shutdown | `SPEC-03`, `ADR-010` | Phase 4 | `IT-MSG-06` |
| `FR-019` | Composable filter pipeline (`IConsumeFilter`, etc.) | `SPEC-03`, `SPEC-06` | Phase 4 | `UT-05` |
| `FR-020` | Configurable concurrent workers (`ConcurrencyLimit`) | `SPEC-09`, `ADR-004` | Phase 5 | `IT-CONC-01` |
| `FR-021` | Conversation-group `RECEIVE TOP (N)` batching | `SPEC-09`, `ADR-004` | Phase 5 | `IT-CONC-04` |
| `FR-022` | Ordered partitioned delivery via `PartitionKey` | `SPEC-04`, `ADR-004` | Phase 5 | `UT-04`, `IT-CONC-02` |
| `FR-023` | Multi-instance competing consumers | `SPEC-09`, `ADR-004` | Phase 5 | `IT-CONC-03` |
| `FR-024` | Transient SQL outage recovery & backoff | `SPEC-08` | Phase 5 | `IT-REL-07` |
| `FR-025` | `IPublishEndpoint.PublishAsync<T>` event broadcast | `SPEC-06`, `ADR-007` | Phase 6 | `IT-MSG-03` |
| `FR-026` | Durable `[sb].[Subscriptions]` registry & caching | `SPEC-04`, `ADR-007` | Phase 6 | `IT-MSG-03` |
| `FR-027` | Native multicast `SEND ON CONVERSATION (@h1, @h2, @hN)` | `SPEC-04`, `ADR-007` | Phase 6 | `IT-MSG-03`, `IT-MSG-04` |
| `FR-028` | Polymorphic event dispatch & deduplication | `SPEC-05`, `ADR-007` | Phase 6 | `IT-MSG-03` |
| `FR-029` | `IRequestClient<T>` async request/response & timeout | `SPEC-06`, `ADR-009` | Phase 7 | `IT-MSG-05` |
| `FR-030` | Dedicated request dialog & reply routing | `SPEC-04`, `ADR-009` | Phase 7 | `IT-MSG-05` |
| `FR-031` | Multi-response (`Response<T1, T2>`) & fault reply | `SPEC-05`, `SPEC-06` | Phase 7 | `IT-MSG-05` |
| `FR-032` | Transactional `RECEIVE` commit/rollback | `SPEC-07`, `ADR-005` | Phase 3, Phase 4 | `IT-TX-03`, `IT-REL-06` |
| `FR-033` | Application-managed transactional `SEND`/`PUBLISH` | `SPEC-07`, `ADR-005` | Phase 8 | `IT-TX-01`, `IT-TX-02` |
| `FR-034` | Consumer access to active `SqlConnection`/`SqlTransaction` | `SPEC-06`, `SPEC-07` | Phase 8 | `IT-TX-03` |
| `FR-035` | Ambient `TransactionScope` local compatibility | `SPEC-07`, `ADR-005` | Phase 8 | `IT-TX-04` |
| `FR-036` | Immediate retries with savepoint isolation | `SPEC-08`, `ADR-008` | Phase 9 | `UT-06`, `IT-REL-01` |
| `FR-037` | Delayed redelivery via native `DialogTimer` | `SPEC-08`, `ADR-008` | Phase 9 | `IT-REL-02` |
| `FR-038` | Native Service Broker DLQ routing & fault headers | `SPEC-08`, `ADR-008` | Phase 9 | `IT-REL-03` |
| `FR-039` | Poison message guard & disabled-queue detection | `SPEC-08`, `ADR-008` | Phase 9 | `IT-REL-04`, `IT-REL-05` |
| `FR-040` | OpenTelemetry tracing (`ActivitySource`) & `Meter` | `SPEC-03`, `SPEC-02` | Phase 10 | `UT-09`, `IT-OBS-01` |
| `FR-041` | Structured `[LoggerMessage]` logging & redaction | `SPEC-08`, `SPEC-10` | Phase 10 | `UT-09` |
| `FR-042` | `IHealthCheck` integration | `SPEC-03`, `SPEC-08` | Phase 10 | `IT-REL-05` |
| `FR-043` | Operational CLI (`script`, `inspect`, `dlq`, `cleanup`) | `SPEC-03`, `ADR-006` | Phase 11 | `IT-TOPO-04`, `IT-REL-03` |
| `FR-044` | Message TTL expiration & encryption/remote routing hooks | `SPEC-05`, `SPEC-10` | Phase 12 | Phase 12 TTL & Routing ITs |

### 3.2 Non-Functional Requirements Traceability

| Req ID | Category | Target | Phase(s) | Verification |
| :--- | :--- | :--- | :--- | :--- |
| `NFR-001` | Reliability | 0% committed message loss on crash | P3, P5, P9 | `IT-REL-06` |
| `NFR-002` | Reliability | Bounded `sys.conversation_endpoints` | P5, P12 | `IT-MSG-02`, Phase 12 Soak |
| `NFR-003` | Reliability | Auto-recovery `<= 35s` post outage | P5 | `IT-REL-07` |
| `NFR-004` | Performance | Idle latency `p50 <= 15ms`, `p99 <= 50ms` | P3, P5, P12 | `ServiceBroker.Net.Benchmarks` |
| `NFR-005` | Performance | `>= 500 msg/s` (batch=1), `>= 2,000 msg/s` (batch=10) | P5, P12 | `ServiceBroker.Net.Benchmarks` |
| `NFR-006` | Performance | `< 0.5ms` & `< 8 KB` alloc framework overhead | P3, P4, P12 | BenchmarkDotNet `MemoryDiagnoser` |
| `NFR-007` | Scalability | `>= 2.5x` throughput at 4 hosts (10ms handler) | P5, P12 | Multi-host benchmark |
| `NFR-008` | Scalability | Idle `< 0.5%` SQL CPU, `<= 1.6` RT/s (8 workers) | P3, P5, P12 | Idle DMV benchmark |
| `NFR-009` | Security | Zero runtime DDL permissions in `ValidateOnly`/`None` | P2, P10, P12 | `IT-SEC-01` |
| `NFR-010` | Security | Parameterized values & allowlist identifier escaping | P1, P2, P3, P12 | `UT-01`, `UT-07` |
| `NFR-011` | Security | Zero leaked credentials or payloads in diagnostics | P10, P12 | `UT-08`, `UT-09` |
| `NFR-012` | Maintainability | Nullable, warnings-as-errors, analyzers, XML docs | P1 (all) | CI `dotnet build -c Release` |
| `NFR-013` | Maintainability | Unit tests `< 15s`, `>= 80%` core coverage | P1 (all) | CI coverage gate |
| `NFR-014` | Observability | OTel Messaging Semantic Conventions & W3C trace | P10 | `UT-09`, `IT-OBS-01` |
| `NFR-015` | Observability | Zero-alloc `[LoggerMessage]` on hot paths | P10 | Analyzer / review gate |
| `NFR-016` | Compatibility | SQL Server 2019, 2022, 2025, Azure SQL MI | P2, P12 | `IT-COMP-02` |
| `NFR-017` | Compatibility | Additive wire protocol backward compatibility (`v1.x`) | P3, P12 | `IT-COMP-01` |
| `NFR-018` | Resources | Pool size checks, 1 conn/worker, `4 MiB` max payload | P3, P5, P12 | `UT-03`, `UT-08`, Soak |
| `NFR-019` | Operations | Idle stop `<= 2s`, drain within `ShutdownTimeout` | P4 | `IT-MSG-06` |
| `NFR-020` | Operations | Idempotent credential-free CLI T-SQL scripts | P11 | `IT-TOPO-04` |

---

## 4. Consolidated Unresolved Questions Register

The following open decisions are explicitly tracked prior to Phase 1 / relevant phase kickoff. Implementing agents MUST NOT silently deviate from the stated recommendations without maintainer approval and an ADR update:

| ID | Topic | Spec Reference | Options | Recommended Default | Decision Needed Before |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `OQ-01` | Open-source license | `SPEC-00` | MIT vs. Apache-2.0 | **MIT** | Phase 1 |
| `OQ-02` | NuGet package ID casing | `SPEC-00` | `ServiceBroker.Net` vs. `ServiceBroker.NET` | **`ServiceBroker.Net`** | Phase 1 |
| `OQ-03` | Reply queue provisioning in least-privilege mode | `SPEC-04`, `SPEC-10`, `ADR-009` | Dynamic per-instance queue vs. static pre-provisioned `ReplyEndpointName` | **Support both** (dynamic in `AutoCreate`, static opt-in for least-privilege) | Phase 7 |
| `OQ-04` | Local target qualifier for `DelayedRetry` dialogs | `SPEC-04` | `'CURRENT DATABASE'` vs. explicit `service_broker_guid` | **`'CURRENT DATABASE'`** | Phase 9 |
| `OQ-05` | Default JSON enum serialization | `SPEC-05` | Numeric integers vs. `JsonStringEnumConverter` | **`JsonStringEnumConverter`** | Phase 3 |
| `OQ-06` | Built-in payload compression (GZip/Brotli) | `SPEC-05` | Include in v1.0 vs. defer to v1.1 (`IMessageSerializer`) | **Defer to v1.1** | Phase 3 |
| `OQ-07` | EF Core integration helper package (`ServiceBroker.Net.EntityFrameworkCore`) | `SPEC-03`, `SPEC-06` | Include in v1.0 vs. separate optional package in v1.1 | **Defer to v1.1** (`ITransactionalBus.UseTransaction(dbContext.Database.GetDbConnection(), dbContext.Database.CurrentTransaction.GetDbTransaction())` works out of the box in v1.0 without taking an EF Core dependency!) | Phase 8 |
