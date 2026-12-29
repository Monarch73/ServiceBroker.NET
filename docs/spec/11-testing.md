# 11 - Testing Strategy & TestBench Architecture

**Document ID:** `SPEC-11`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Unified `ServiceBroker.Net.Tests` host (`Unit`, `Integration`, `E2E`, `Performance`), real SQL Server testing, `ServiceBroker.Net.TestBench` (REST + Streamable HTTP MCP), concrete test catalog (`UT-*`, `IT-*`, `E2E-*`, `PERF-*`), and CI quality gates.

---

## 1. Testing Philosophy

ServiceBroker.NET is a **Client–Server transactional messaging broker** whose correctness depends on **both** real SQL Server Service Broker semantics (`WAITFOR (RECEIVE)`, conversation group locks, `SAVE TRANSACTION`, `BEGIN CONVERSATION TIMER`, `POISON_MESSAGE_HANDLING`, multicast `SEND`) **and** real HTTP/2 gRPC streaming semantics (`ACK`/`NACK`, delivery leases, atomic consume-and-forward, reconnect recovery, Management REST/WebUI).

Therefore:
- **Unit tests (`[TestCategory("Unit")]`)** verify pure logic across `Abstractions`, `Client`, `Service`, and `TestBench` in `< 15 seconds` with zero external dependencies (`NFR-013`).
- **Integration tests (`[TestCategory("Integration")]`)** run directly against a **real SQL Server** instance (`Testcontainers.MsSql` or `SERVICEBROKER_TEST_SQL_CONNECTION`) and in-process `ServiceBroker.Net.Service` + `ServiceBroker.Net.Client` (via `WebApplicationFactory` / Kestrel HTTP/2) to verify every SQL and gRPC mechanic phase by phase.
- **TestBench-Assisted End-to-End tests (`[TestCategory("E2E")]`)** exercise the **actual Dockerized `ServiceBroker.Net.Service` Linux container**, SQL Server, and `ServiceBroker.Net.Client` orchestrated through **`ServiceBroker.Net.TestBench`'s REST API** (combining black-box client flows with white-box SQL DMV verification and guarded fault injection; [ADR-013](adr/ADR-013.md)).
- **Performance & Soak tests (`[TestCategory("Performance")]`)** verify `NFR-002`, `NFR-004`–`NFR-008`, and `NFR-018` reproducibly.

Mocking SQL Server is **never** sufficient to mark a transport, provisioning, transaction, concurrency, or reliability phase done.

---

## 2. Unified Test Project & Tooling (`ServiceBroker.Net.Tests`)

Per [ADR-013](adr/ADR-013.md), all automated tests live inside the single **`src/ServiceBroker.Net.Tests`** MSTest 4.x host project, segmented strictly by `[TestCategory(...)]`:

| Test Category | Command Filter | Dependencies | Execution Speed Target |
| :--- | :--- | :--- | :--- |
| **`Unit`** | `dotnet test --filter TestCategory=Unit` | Mocked `IServiceBrokerTransport` / `IBrokerGrpcTransport`, `FakeTimeProvider`, in-memory DI | `< 15 seconds` (`NFR-013`) |
| **`Integration`** | `dotnet test --filter TestCategory=Integration` | Real SQL Server (`Testcontainers.MsSql` or `SERVICEBROKER_TEST_SQL_CONNECTION`) + Kestrel HTTP/2 `Service` + `Client` | `< 3 minutes` |
| **`E2E`** | `dotnet test --filter TestCategory=E2E` | Containerized `Service` stack (Service + optional/external MSSQL) + `ServiceBroker.Net.TestBench` container (REST + MCP) | `< 3 minutes` |
| **`Performance`** | `dotnet test --filter TestCategory=Performance` | BenchmarkDotNet micro-harness + containerized SQL Server + `Service` + `Client` | Run on perf / release gates |

---

## 3. SQL Server & TestBench Environment Design

### 3.1 Ephemeral Test Databases (Parallel-Safe Isolation for `Integration`)
- `Testcontainers.MsSql` starts a **single shared SQL Server 2022 container** per test assembly run (or connects to an externally supplied SQL Server via `SERVICEBROKER_TEST_SQL_CONNECTION`).
- Each integration test class creates an **isolated fresh database** (`sb_test_{guid}`) with Service Broker enabled (`is_broker_enabled = 1` by default) and drops it on cleanup (`ALTER DATABASE [sb_test_<guid>] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [sb_test_<guid>];`).
- Special SQL fixtures:
  - **Broker-Disabled Fixture:** Runs `ALTER DATABASE [sb_test_<guid>] SET DISABLE_BROKER` to verify `FR-006` (`ServiceBrokerNotEnabledException`).
  - **Least-Privilege SQL Login Fixture:** Grants ONLY runtime permissions defined in [10 - Security](10-security.md) (zero DDL rights) to verify `NFR-009`.

### 3.2 `ServiceBroker.Net.TestBench` Role in `E2E` Tests & AI Agent Workflows (`FR-050`, `FR-051`)
- The **Service Stack** (`deploy/docker-compose.service.yml`) runs `ServiceBroker.Net.Service` + optional `mssql` (or points to an external SQL Server).
- The **TestBench Stack** (`deploy/docker-compose.testbench.yml`) ships **only** `ServiceBroker.Net.TestBench` (ASP.NET Core Linux container serving OpenAPI REST at `/api/testbench/...` and Streamable HTTP MCP at `/mcp`).
- `TestBench` connects to **both**:
  1. **SQL Server directly (`Microsoft.Data.SqlClient`)** — inside-view DMV inspection (`sys.service_queues`, `sys.conversation_endpoints`, `sys.transmission_queue`, `[sb].*` tables), corrupt-byte seeding, and guarded fault injection (`KILL <spid>`, `ALTER QUEUE ... STATUS = OFF`, `SET NEW_BROKER`, guarded by `AllowedTestDatabasePrefix = "sb_test_"`, `NFR-022`).
  2. **`ServiceBroker.Net.Service` (via `ServiceBroker.Net.Client` gRPC + Management HTTP API)** — seeding typed/batch/partitioned messages, attaching controllable dynamic test consumers, asserting captured deliveries, and verifying Management API / WebUI state.

---

## 4. Test Categories & Concrete Acceptance Criteria

### 4.1 Unit Tests (`UT-*`, `[TestCategory("Unit")]`)

| Test ID | Target Area | Acceptance Criteria |
| :--- | :--- | :--- |
| `UT-01` | Identifier & SQL Escaping | Rejects SQL injection strings (`]; DROP TABLE dbo.Orders; --`), uppercase/invalid endpoint names, oversized names on both `Service` config and gRPC `RegisterEndpoint`; escapes valid identifiers deterministically (`NFR-010`). |
| `UT-02` | Message Type Registry & URNs | Never emits `AssemblyQualifiedName`; resolves `[MessageType]` overrides and kebab-case defaults; rejects duplicate URN mappings and unannotated generics (`FR-001`, `FR-002`). |
| `UT-03` | Envelope Serialization & Upcasting | Round-trips all envelope fields (UUIDv7, UTC ISO-8601, headers, payload, `JsonStringEnumConverter`); skips unknown JSON fields (`v2 -> v1`); handles missing optional fields (`v1 -> v2`); runs `IMessageUpcaster` chains; rejects payloads `> MaxMessageSizeBytes` (`FR-003`–`FR-005`, `NFR-017`, `NFR-018`). |
| `UT-04` | Partition Key Hashing | `XxHash32(PartitionKey) % PoolSize` is 100% deterministic across runs/processes and distributes 10,000 keys with `< 15%` max bucket skew (`FR-022`). |
| `UT-05` | Client Middleware Pipeline & Atomic Buffer | Executes `IConsumeFilter`/`ISendFilter`/`IPublishFilter` in FIFO order; resolves scoped DI per message; discards buffered downstream sends/publishes/responses on exception and attaches them to `DeliveryAck` on success (`FR-016`, `FR-019`, `FR-047`). |
| `UT-06` | Retry, Lease & Backoff Policies | Using `FakeTimeProvider`, verifies `None`, `Immediate`, `Interval`, `Intervals`, `Exponential` + jitter bounds, `Handle<T>` / `Ignore<T>`, long-immediate-delay warning (`> 30s`), gRPC reconnect backoff, and delivery lease heartbeat/expiry math (`FR-024`, `FR-036`, `FR-046`). |
| `UT-07` | Error XML Parser | Safely parses SQL Server `Error` XML (`<Code>`, `<Description>`) and rejects XXE/DTD payloads (`FR-012`, `NFR-010`). |
| `UT-08` | Config, Platform Boundaries & Pool Guardrails | Fails fast on `DedicatedServiceWorkerConnections >= MaxPoolSize`; warns at `> 70%`; accepts `EngineEdition IN (2, 3, 4, 8)` and rejects `5` (Azure SQL DB), `6`, `9`, `11` with `ServiceBrokerUnsupportedEngineException`; scrubs connection string passwords from all exception/log messages (`FR-006`, `NFR-011`, `NFR-016`, `NFR-018`). |
| `UT-09` | OTel, Logging & WebUI Payload Redaction | `ActivityListener` verifies W3C `traceparent` injection/extraction and OTel tags across gRPC + envelope; log sink and Management API DTO mappers verify zero raw payloads or secrets emitted by default (`FR-040`, `FR-041`, `FR-048`, `NFR-011`, `NFR-014`). |
| `UT-10` | Project Dependency & TestBench Safety Guards | Asserts `Abstractions` and `Client` assemblies have zero reference to `Microsoft.Data.SqlClient` (`ADR-011`), `Service` has zero reference to `TestBench` (`NFR-022`), and TestBench destructive guards reject non-test DB names (`NFR-022`). |
| `UT-11` | Management API Guardrails | Verifies `ReadOnlyMode = true` blocks mutating Management endpoints and `POST /api/v1/admin/cleanup-dialogs` rejects calls unless `AllowAdministrativeDialogCleanup = true`, `confirmForce = true`, and `olderThanMinutes > 0` (`FR-049`, `ADR-012`). |

> **Note on `ServiceBroker.Net.Testing` (`ITestHarness`):** `TestHarnessOptions.RequireRegisteredEndpoints` defaults to `false` so unit tests can assert `harness.Sent` without registering consumer endpoints for every target. Set `RequireRegisteredEndpoints = true` to enforce `EndpointNotFoundException` parity with `ServiceBroker.Net.Service` on unregistered `Send`, `Request`, and `AlternateEndpoint` targets.

### 4.2 Topology & Provisioning Integration Tests (`IT-TOPO-*`, `[TestCategory("Integration")]`)

| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-TOPO-01` | Fresh Database Auto-Provisioning | `Service` creates schema, message types, contracts, queues, DLQ queues, services, and metadata tables; records version + `service_broker_guid` in `[sb].[SchemaVersions]` (`FR-007`, `FR-009`). |
| `IT-TOPO-02` | Concurrent `Service` Startup Race | 5 `Service` instances start simultaneously against an empty database; `sp_getapplock` serializes provisioning cleanly with 0 SQL errors (`FR-007`). |
| `IT-TOPO-03` | `ValidateOnly` & Disabled Broker | `ValidateOnly` succeeds under least-privilege user after provisioning, fails with `TopologyValidationException` if a queue is dropped; disabled broker throws `ServiceBrokerNotEnabledException` (`FR-006`, `FR-008`, `NFR-009`). |
| `IT-TOPO-04` | Management API T-SQL Script Idempotency | Executing `GET /api/v1/topology/script` output twice consecutively against a fresh SQL Server database succeeds with identical catalog state and zero hardcoded credentials (`FR-049`, `NFR-020`). |

### 4.3 Core Messaging, Pub/Sub & Request/Response Integration Tests (`IT-MSG-*`, `[TestCategory("Integration")]`)

| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-MSG-01` | Point-to-Point Client ↔ Service ↔ SQL Send & Receive | `Client` sends 100 typed commands to `"orders"` via gRPC; `Service` writes to native SQL queue and streams to consumer `Client`; verifies exact payloads, headers, `CorrelationId`, and `CausationId` propagation (`FR-010`, `FR-011`, `FR-014`, `FR-015`, `FR-045`). |
| `IT-MSG-02` | Dialog Reuse, `EndDialog`/`Error` & Recycling | Sends 2,000 messages with `MaxMessagesPerDialog = 50` and `DialogPoolSize = 4`; verifies dialogs reuse and rotate cleanly via two-way `EndDialog` handshake on target and initiator bus queues, handle injected `Error` messages, and leave zero leaked `DI` endpoints (`FR-012`, `FR-013`, `NFR-002`). |
| `IT-MSG-03` | Publish/Subscribe Multicast Fan-Out | 1 event published via `Client` delivers 1 copy to 3 subscribed endpoints via single SQL multicast `SEND`; 0-subscriber publish succeeds cleanly; polymorphic base interface subscriber receives derived event without duplicates (`FR-025`–`FR-028`). |
| `IT-MSG-04` | Multicast Broken Handle Recovery | Manually ends/errors 1 of 3 pooled subscriber dialogs in SQL Server; next `PublishAsync` detects broken handle in `Service`, refreshes it autonomously, and delivers to all 3 subscribers (`FR-027`). |
| `IT-MSG-05` | Request/Response Happy Path, Multi-Response, Timeout & Fault | Tests `GetResponseAsync<T>`, `GetResponseAsync<T1, T2>`, consumer fault -> `RequestFaultException`, slow consumer -> `RequestTimeoutException`, across multiple `Service` replicas with clean dialog closure (`FR-029`–`FR-031`). |
| `IT-MSG-06` | Graceful Shutdown Drain (`Client` & `Service`) | Starts 4 slow consumers (2s work each), triggers `StopAsync` on `Client` and then `Service`; verifies all 4 finish and commit cleanly within `ShutdownTimeout` while idle streams/`WAITFOR` stop in `<= 2s` (`FR-018`, `NFR-019`). |

### 4.4 Concurrent Processing Integration Tests (`IT-CONC-*`, `[TestCategory("Integration")]`)

| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-CONC-01` | Parallel Unordered Consumption | Sends 64 messages (no `PartitionKey`, `DialogPoolSize = 16`, `ConcurrencyLimit = 8`) where each consumer sleeps 200ms; verifies total elapsed time `< 3s` (proving genuine concurrency across conversation groups + gRPC credits) (`FR-020`). |
| `IT-CONC-02` | Strict Partitioned Ordering | Sends 100 numbered messages with `PartitionKey = "order-42"` across `ConcurrencyLimit = 8`, 2 `Service` replicas, and 2 `Client` hosts; asserts consumed sequence is strictly `[1..100]` (`FR-022`). |
| `IT-CONC-03` | Multi-Instance Competing Consumers | 3 independent `Client` hosts connected across 2 `Service` replicas consume 1,000 messages from one queue; verifies every `MessageId` is processed once (1,000 total, 0 duplicates, 0 losses) and work distributes across hosts (`FR-023`). |
| `IT-CONC-04` | Receive Batching (`ReceiveBatchSize = 10`) | Enqueues 50 messages on 1 dialog; verifies `Service` retrieves and streams all 50 in exact order in `<= 10` SQL `RECEIVE` batches (`FR-021`). |

### 4.5 Transaction, Atomic Pipeline & Lease Integration Tests (`IT-TX-*`, `[TestCategory("Integration")]`)

| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-TX-01` | Atomic Multi-Message Batch (`SendBatchAsync` / `PublishBatchAsync`) | Commits all messages in a batch atomically in SQL Server; simulated failure on message `k` inside `Service` rolls back the entire batch leaving 0 messages in SQL queues (`FR-047`). |
| `IT-TX-02` | Autonomous Dialog Creation Under Rollback | Starts empty dialog pool, forces a rollback on a `RECEIVE` or batch transaction after lazy dialog creation; subsequent committed send succeeds using the valid persisted dialog without invalid-handle errors (`FR-013`, `ADR-011`). |
| `IT-TX-03` | Atomic Consume-and-Forward (`ACK` Commit vs. Failure Discard) | Consumer calls `context.PublishAsync(evt)` and `context.SendAsync(cmd)`. On success, `RECEIVE` + both downstream SQL `SEND`s commit atomically; on consumer throw before completion, buffered downstream messages are discarded and never sent (`FR-032`, `FR-047`). |
| `IT-TX-04` | Delivery Lease Renewal & Expiry Rollback | Slow consumer with heartbeat keeps a 5s lease alive across 12s of work and commits cleanly; frozen/non-heartbeating client triggers `DeliveryLeaseTimeout` rollback in `Service` and message redelivers to another client cleanly (`FR-046`). |

### 4.6 Reliability, Retry, Poison & Crash Recovery Tests (`IT-REL-*`, `[TestCategory("Integration")]`)

| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-REL-01` | Tier 1 Immediate Retries (`Client`) | Consumer buffers a downstream send and throws on attempts 1 & 2, succeeds on attempt 3; verifies **only 1** downstream message is sent (attempts 1 & 2 discarded) and `0` SQL rollbacks occurred (`FR-036`). |
| `IT-REL-02` | Tier 2 Delayed Redelivery (`DialogTimer`) | Consumer exhausts immediate retries and sends `NACK(DelayedRedelivery, 2s)`; verifies conversation group lock releases immediately (second message processes without waiting 2s), and original message redelivers after `>= 2s` with `RedeliveryAttempt == 1` (`FR-037`). |
| `IT-REL-03` | Native DLQ Routing & Management API Replay | Exhausted retries and corrupt raw JSON bytes route to `[sb].[q_orders_dlq]` with full fault headers; `POST /api/v1/endpoints/orders/dlq/replay` atomically moves valid message back to `[sb].[q_orders]` where consumer succeeds (`FR-038`, `FR-049`). |
| `IT-REL-04` | Client Crash-Loop & Doomed TX `PoisonMessageGuard` | Repeated client stream aborts / forced `XACT_STATE() = -1` rollbacks on the same message quarantine to DLQ on attempt 3 **before** SQL Server's 5-rollback threshold, keeping `is_receive_enabled = 1` (`FR-039`). |
| `IT-REL-05` | Queue Disabled Detection & Health Check | Executing `ALTER QUEUE [sb].[q_orders] WITH STATUS = OFF` causes `Service` to log Critical `EventId 5001` and transition `/health/ready` to `HealthStatus.Unhealthy` (`FR-039`, `FR-042`). |
| `IT-REL-06` | Unclean `SIGKILL` Crash Recovery (`Client` & `Service`) | Spawns child `Client` (and `Service`) processes consuming 200 messages, kills abruptly (`Process.Kill(entireProcessTree: true)`) mid-flight, restarts; verifies 100% of 200 messages complete (`NFR-001`). |
| `IT-REL-07` | Transient SQL & `Service` Outage Recovery | Kills active SQL sessions via `KILL <spid>` AND restarts `Service` mid-load; verifies `Service` SQL workers and `Client` gRPC streams recover via backoff and drain 100% of queued messages (`FR-024`, `NFR-003`). |
| `IT-REL-08` | `NEW_BROKER` Restore Recovery | Executes `ALTER DATABASE [sb_test_<guid>] SET NEW_BROKER WITH ROLLBACK IMMEDIATE`; verifies `Service` detects stale handles, purges `[sb].[DialogPool]`, and resumes sending cleanly (`FR-013`). |

### 4.7 Compatibility, Security & Observability Tests (`IT-COMP-*`, `IT-SEC-*`, `IT-OBS-*`)

| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-COMP-01` | Golden v1.0 Wire Envelope & Protobuf Compatibility | Deserializes checked-in golden v1.0 JSON envelopes alongside extended v1.x envelopes with unknown fields (`NFR-017`). |
| `IT-COMP-02` | SQL Server 2019 & 2022 Matrix | Integration test suite passes against both `mcr.microsoft.com/mssql/server:2019-latest` and `2022-latest` (`NFR-016`). |
| `IT-SEC-01` | Least-Privilege `Service` Runtime + Zero-SQL `Client` | Executes full Send, Publish, Consume, Request/Response (static reply endpoint), Delayed Retry, DLQ, and HealthCheck with `Service` using a zero-DDL SQL role and `Client` having zero SQL config (`NFR-009`). |
| `IT-OBS-01` | End-to-End OpenTelemetry Propagation | Verifies consumer `Activity.ParentId` links across Producer `Client` -> gRPC -> `Service` -> SQL Service Broker -> `Service` -> gRPC -> Consumer `Client`, with accurate counters (`FR-040`, `NFR-014`). |

### 4.8 TestBench-Assisted End-to-End Container Tests (`E2E-*`, `[TestCategory("E2E")]`)

| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `E2E-01` | Full Containerized Stack Smoke & External-SQL Portability | Boots `Service` Linux container (non-root UID, separate `:5000` HTTP / `:5001` gRPC ports) against SQL Server + attaches `TestBench` container; verifies `/health/ready = 200 OK`, unauthenticated WebUI loads at `/`, and OpenAPI specs resolve (`FR-048`, `FR-052`, `NFR-021`). |
| `E2E-02` | TestBench REST Orchestrated Pipeline & Inside-View Verification | Uses `TestBench` REST API to configure test consumers, seed point-to-point + Pub/Sub + partitioned + Request/Response messages, verifies captured deliveries AND asserts SQL DMV inside-view (`sys.conversation_endpoints`, `[sb].[Subscriptions]`, zero queue residue) (`FR-050`). |
| `E2E-03` | Monitoring WebUI & Management API DLQ Operations + Payload Redaction | Seeds failing message via `TestBench`, verifies DLQ appears in `Service` Management API & WebUI **without raw payload** (`NFR-011`), replays message via Management API, verifies test consumer succeeds and DLQ drains to 0 (`FR-048`, `FR-049`). |
| `E2E-04` | TestBench Guarded Fault Injection & Recovery | Triggers `kill-worker-spids` and `disable-queue` / `enable-queue` via `TestBench` REST API; verifies `/health/ready` transitions `Unhealthy -> Healthy` and queued messages drain with 0 loss (`FR-024`, `FR-039`, `FR-050`, `NFR-022`). |
| `E2E-05` | TestBench Streamable HTTP MCP Tool Verification | Connects an MCP HTTP client to `http://<testbench>:5100/mcp`, lists tools, invokes `get_pipeline_overview`, `query_sql_broker_dmvs`, `seed_test_messages`, and `get_captured_deliveries`, asserting structured accurate results (`FR-051`). |

### 4.9 Performance & Soak Tests (`PERF-*`, `[TestCategory("Performance")]`)
- Implemented in Phase 12 inside `ServiceBroker.Net.Tests` matching all 7 scenarios in [09 - Concurrency and Performance](09-performance.md#7-performance-testing-methodology) (`NFR-002`, `NFR-004`–`NFR-008`, `NFR-018`).

---

## 5. Quality Gates (CI/CD Pipeline)

Every pull request / phase completion MUST pass:
1. `dotnet build --configuration Release` with zero warnings (`TreatWarningsAsErrors = true`, `NFR-012`).
2. `dotnet test src/ServiceBroker.Net.Tests --filter TestCategory=Unit` (100% pass, `< 15s`, `NFR-013`).
3. `dotnet test src/ServiceBroker.Net.Tests --filter TestCategory=Integration` against SQL Server 2022 container (100% pass).
4. From Phase 11 onward: `dotnet test src/ServiceBroker.Net.Tests --filter TestCategory=E2E` against Dockerized `Service` + `MSSQL` + `TestBench` containers (100% pass).
5. Static/automated check confirming:
   - Zero occurrences of `WITH CLEANUP` in automated messaging runtime code paths (`ADR-003`).
   - Zero occurrences of `AssemblyQualifiedName` in wire serialization (`ADR-002`).
   - Zero references to `Microsoft.Data.SqlClient` in `Abstractions` or `Client` (`ADR-011`).
   - Zero references to `TestBench` in `Service`, `Client`, or `Abstractions` (`NFR-022`).
6. Line coverage report confirming `>= 80%` across `Abstractions`, `Client`, and `Service` core assemblies (`NFR-013`).
