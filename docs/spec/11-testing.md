# 11 - Testing Strategy

**Document ID:** `SPEC-11`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Unit testing, SQL Server integration testing, concurrency/transaction/crash/delivery/compatibility/performance test suites, test environment design, and acceptance gates.

---

## 1. Testing Philosophy

ServiceBroker.NET is a **transactional messaging framework** whose correctness depends directly on real SQL Server Service Broker semantics (conversation group locks, `WAITFOR RECEIVE`, `SAVE TRANSACTION`, `BEGIN CONVERSATION TIMER`, `POISON_MESSAGE_HANDLING`, and multicast `SEND`).

Therefore:
- **Unit tests** verify pure logic (serialization, URN naming, validation, pipeline composition, retry math, backoff, SQL generation, header propagation) in milliseconds with zero external dependencies.
- **Integration tests against REAL SQL Server** are **mandatory** for every transport, topology, concurrency, transaction, retry, and recovery phase. Mocking SQL Server is **never** sufficient to verify Service Broker behavior!

---

## 2. Test Projects & Tooling

| Project | Framework | Purpose | Execution Speed Target |
| :--- | :--- | :--- | :--- |
| `src/ServiceBroker.Net.Tests` | `MSTest` 4.x | Unit tests (mocked `IServiceBrokerTransport`, `FakeTimeProvider`, in-memory DI) | `< 15 seconds` |
| `src/ServiceBroker.Net.IntegrationTests` | `MSTest` 4.x + `Testcontainers.MsSql` | Real SQL Server 2022 (and 2019 in CI matrix) end-to-end tests | `< 3 minutes` full suite |
| `src/ServiceBroker.Net.Benchmarks` | `BenchmarkDotNet` | Micro- and macro-performance & allocation benchmarks | Run on release/perf branches |

---

## 3. SQL Server Test Environment Design

### 3.1 Ephemeral Test Databases (Parallel-Safe Isolation)
- `Testcontainers.MsSql` starts a **single shared SQL Server 2022 container** per test assembly run (`[AssemblyInitialize]` / `[AssemblyCleanup]`), OR uses an externally supplied connection string via `SERVICEBROKER_TEST_SQL_CONNECTION` environment variable (for local SQL Server / CI runners without Docker-in-Docker).
- Each test class or test method creates an **isolated fresh database** (`sb_test_{guid}`) with Service Broker enabled (`CREATE DATABASE [sb_test_<guid>]` has `is_broker_enabled = 1` by default) and drops it on cleanup (`ALTER DATABASE [sb_test_<guid>] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [sb_test_<guid>];`).
- **Benefit:** 100% deterministic test isolation, parallel test execution with zero cross-test queue/dialog contamination, and exact verification of `AutoCreate`, `ValidateOnly`, and least-privilege SQL users!

### 3.2 Special Test Fixtures
- **Broker-Disabled Database Fixture:** Creates a database and runs `ALTER DATABASE [sb_test_<guid>] SET DISABLE_BROKER` to verify `FR-006` (`ServiceBrokerNotEnabledException`).
- **Least-Privilege SQL Login Fixture:** Creates a restricted SQL user granted ONLY the least-privilege permissions defined in [10 - Security](10-security.md) (zero DDL rights) to verify `NFR-009`.

---

## 4. Test Categories & Concrete Acceptance Criteria

### 4.1 Unit Testing (`UT-*`)
| Test ID | Target Area | Acceptance Criteria |
| :--- | :--- | :--- |
| `UT-01` | Identifier & SQL Escaping | Rejects SQL injection strings (`]; DROP TABLE dbo.Orders; --`), uppercase/invalid endpoint names, oversized names; escapes valid identifiers deterministically (`NFR-010`). |
| `UT-02` | Message Type Registry & URNs | Never emits `AssemblyQualifiedName`; resolves `[MessageType]` overrides and kebab-case defaults; rejects duplicate URN mappings and unannotated generics (`FR-001`, `FR-002`). |
| `UT-03` | Envelope Serialization & Upcasting | Round-trips all envelope fields (UUIDv7, UTC ISO-8601, headers, payload); skips unknown JSON fields (`v2 -> v1`); handles missing optional fields (`v1 -> v2`); runs `IMessageUpcaster` chains; rejects payloads `> MaxMessageSizeBytes` (`FR-003`, `FR-004`, `FR-005`, `NFR-017`). |
| `UT-04` | Partition Key Hashing | `XxHash32(PartitionKey) % PoolSize` is 100% deterministic across runs/processes and distributes 10,000 keys with `< 15%` max bucket skew (`FR-022`). |
| `UT-05` | Middleware Pipeline & Filters | Executes `IConsumeFilter`/`ISendFilter`/`IPublishFilter` in FIFO order; supports short-circuiting and scoped DI resolution (`FR-016`, `FR-019`). |
| `UT-06` | Retry & Backoff Policies | Using `FakeTimeProvider`, verifies `None`, `Immediate`, `Interval`, `Intervals`, `Exponential` + jitter bounds, `Handle<T>` / `Ignore<T>` filters, and long-immediate-delay warning (`FR-036`). |
| `UT-07` | Error XML Parser | Safely parses SQL Server `Error` XML (`<Code>`, `<Description>`) and rejects XXE/DTD payloads (`FR-012`, `NFR-010`). |
| `UT-08` | Configuration, Platform Boundaries & Pool Guardrails | Fails fast on `DedicatedWorkerConnections >= MaxPoolSize`; warns at `> 70%`; accepts `EngineEdition IN (2, 3, 4, 8)` and rejects `5` (Azure SQL DB), `6`, `9`, `11` with `ServiceBrokerUnsupportedEngineException`; scrubs connection string passwords from all exception/log messages (`FR-006`, `NFR-011`, `NFR-016`, `NFR-018`). |
| `UT-09` | OpenTelemetry & Logging Redaction | `ActivityListener` verifies W3C `traceparent` injection/extraction and OTel tags; log sink verifies zero raw payloads or secrets emitted by default (`FR-040`, `FR-041`, `NFR-011`, `NFR-014`). |

### 4.2 Topology & Provisioning Integration Tests (`IT-TOPO-*`)
| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-TOPO-01` | Fresh Database Auto-Provisioning | Creates schema, message types, contracts, queues, DLQ queues, services, and metadata tables; records version in `[sb].[SchemaVersions]` (`FR-007`, `FR-009`). |
| `IT-TOPO-02` | Concurrent Startup Race | 5 host instances start simultaneously against an empty database; `sp_getapplock` serializes provisioning cleanly with 0 SQL errors (`FR-007`). |
| `IT-TOPO-03` | `ValidateOnly` & Disabled Broker | `ValidateOnly` succeeds under least-privilege user after provisioning, fails with `TopologyValidationException` if a queue is dropped; disabled broker throws `ServiceBrokerNotEnabledException` (`FR-006`, `FR-008`, `NFR-009`). |
| `IT-TOPO-04` | CLI Script Idempotency | Executing `servicebroker-cli script` output twice consecutively against a fresh database succeeds with identical catalog state (`FR-043`, `NFR-020`). |

### 4.3 Core Messaging, Pub/Sub & Request/Response Integration Tests (`IT-MSG-*`)
| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-MSG-01` | Point-to-Point Send & Receive | Sends 100 typed commands to `"orders"`; consumer receives all 100 with exact payloads, headers, `CorrelationId`, and `CausationId` propagation (`FR-010`, `FR-011`, `FR-014`, `FR-015`). |
| `IT-MSG-02` | Dialog Reuse, `EndDialog`/`Error` Handling & Recycling | Sends 2,000 messages with `MaxMessagesPerDialog = 50` and `DialogPoolSize = 4`; verifies dialogs are reused rather than created per message, rotate cleanly via two-way `EndDialog` handshake on both target and initiator bus queues, handle injected `Error` system messages by invalidating broken slots, and leave zero leaked `DI` endpoints in `sys.conversation_endpoints` (`FR-012`, `FR-013`, `NFR-002`). |
| `IT-MSG-03` | Publish/Subscribe Multicast Fan-Out | 1 event published to 3 subscribed endpoints delivers 1 copy to each endpoint via single multicast `SEND`; 0-subscriber publish succeeds cleanly; polymorphic base interface subscriber receives derived event without duplicates (`FR-025`, `FR-026`, `FR-027`, `FR-028`). |
| `IT-MSG-04` | Multicast Broken Handle Recovery | Manually ends/errors 1 of 3 pooled subscriber dialogs in SQL Server; next `PublishAsync` detects broken handle, refreshes it, and delivers to all 3 subscribers (`FR-027`). |
| `IT-MSG-05` | Request/Response Happy Path, Multi-Response, Timeout & Fault | Tests `GetResponseAsync<T>`, `GetResponseAsync<T1, T2>`, consumer exception -> `RequestFaultException`, slow consumer -> `RequestTimeoutException`, and confirms clean dialog closure in `sys.conversation_endpoints` (`FR-029`, `FR-030`, `FR-031`). |
| `IT-MSG-06` | Graceful Shutdown Drain | Starts 4 slow consumers (2s work each), triggers `StopAsync`; verifies all 4 finish and commit cleanly within `ShutdownTimeout` while idle workers stop in `< 2s` (`FR-018`, `NFR-019`). |

### 4.4 Concurrent Processing Integration Tests (`IT-CONC-*`)
| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-CONC-01` | Parallel Unordered Consumption | Sends 64 messages (no `PartitionKey`, `DialogPoolSize = 16`, `ConcurrencyLimit = 8`) where each consumer sleeps 200ms; verifies total elapsed time `< 3s` (proving genuine concurrency across conversation groups, not sequential 12.8s) (`FR-020`). |
| `IT-CONC-02` | Strict Partitioned Ordering | Sends 100 numbered messages with `PartitionKey = "order-42"` across `ConcurrencyLimit = 8` and 2 host instances; asserts consumed sequence is strictly `[1..100]` (`FR-022`). |
| `IT-CONC-03` | Multi-Instance Competing Consumers | 3 independent `IHost` instances consume 1,000 messages from one queue; verifies every `MessageId` is processed exactly once (1,000 total, 0 duplicates, 0 losses) and all 3 hosts receive work (`FR-023`). |
| `IT-CONC-04` | Receive Batching (`ReceiveBatchSize = 10`) | Enqueues 50 messages on 1 dialog; verifies consumer processes all 50 in exact order in `<= 10` SQL `RECEIVE` batches (`FR-021`). |

### 4.5 Transaction Rollback & Atomicity Tests (`IT-TX-*`)
| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-TX-01` | Application TX Commit & Rollback | Inserts row in `dbo.TestOrders` + `txBus.PublishAsync` in same `SqlTransaction`: on `CommitAsync`, BOTH row and message appear; on `RollbackAsync`, NEITHER row nor message exists (`FR-033`). |
| `IT-TX-02` | Autonomous Dialog Creation Under Caller Rollback | Starts empty dialog pool, opens caller `SqlTransaction`, calls `txBus.SendAsync`, then rolls back caller tx; subsequent committed `txBus.SendAsync` succeeds using the valid pooled dialog without invalid-handle errors (`FR-033`, `ADR-005`). |
| `IT-TX-03` | Consumer Atomic DB Write + Downstream Publish | Consumer inserts into `dbo.ProcessedOrders` using `context.Database` and calls `context.PublishAsync`. On success, all 3 (`RECEIVE`, `INSERT`, `SEND`) commit atomically. On exception after `INSERT`+`PublishAsync`, savepoint rollback leaves `dbo.ProcessedOrders` untouched and zero downstream messages sent (`FR-032`, `FR-034`). |
| `IT-TX-04` | Ambient `TransactionScope` Without MSDTC | Enlists `PublishAsync` inside `TransactionScope(TransactionScopeAsyncFlowOption.Enabled)` on Linux SQL container (no MSDTC available); verifies commit and rollback both succeed locally (`FR-035`). |

### 4.6 Reliability, Retry, Poison & Crash Recovery Tests (`IT-REL-*`)
| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-REL-01` | Immediate Retries + Savepoint Cleanup | Consumer writes a row to `dbo.Attempts` and throws on attempts 1 & 2, succeeds on attempt 3; verifies `dbo.Attempts` has **only 1 row** (attempts 1 & 2 rolled back by savepoint) and message succeeds (`FR-036`). |
| `IT-REL-02` | Delayed Redelivery via `DialogTimer` | Consumer fails immediately, schedules 2s delayed retry; verifies conversation group lock releases immediately (second message processes without waiting 2s), and original message redelivers after `>= 2s` with `RedeliveryAttempt == 1` (`FR-037`). |
| `IT-REL-03` | Dead-Letter Queue Routing & CLI Replay | Exhausted retries and corrupt raw JSON bytes route to `[sb].[q_orders_dlq]` with full fault headers; `servicebroker-cli dlq replay` moves valid message back to `[sb].[q_orders]` where it succeeds (`FR-038`, `FR-043`). |
| `IT-REL-04` | Doomed Transaction (`XACT_STATE() = -1`) & Poison Guard | Consumer triggers SQL error under `XACT_ABORT ON` (forcing `XACT_STATE() = -1`) repeatedly; `PoisonMessageGuard` quarantines message to DLQ on attempt 3 **before** SQL Server's 5-rollback threshold, keeping queue `is_receive_enabled = 1` (`FR-039`). |
| `IT-REL-05` | Queue Disabled Detection & Health Check | Manually executes `ALTER QUEUE [sb].[q_orders] WITH STATUS = OFF`; worker logs Critical `EventId 5001` and `ServiceBrokerHealthCheck` returns `HealthStatus.Unhealthy` (`FR-039`, `FR-042`). |
| `IT-REL-06` | Unclean Process Crash (`SIGKILL`) Recovery | Spawns a child `.NET` worker process consuming 200 messages, kills it abruptly (`Process.Kill(entireProcessTree: true)`) mid-flight, restarts worker; verifies 100% of 200 messages complete (`NFR-001`). |
| `IT-REL-07` | Transient SQL Server Outage Recovery | Kills active worker SQL sessions via `KILL <spid>` (and restarts SQL container in extended test); verifies workers recover via backoff without crashing host and drain remaining queued messages (`FR-024`, `NFR-003`). |
| `IT-REL-08` | `NEW_BROKER` Restore Recovery | Executes `ALTER DATABASE [sb_test_<guid>] SET NEW_BROKER WITH ROLLBACK IMMEDIATE` simulating a restored DB; verifies pool detects stale handles and resumes sending cleanly (`FR-013`). |

### 4.7 Compatibility & Security Tests (`IT-COMP-*` / `IT-SEC-*`)
| Test ID | Scenario | Acceptance Criteria |
| :--- | :--- | :--- |
| `IT-COMP-01` | Golden v1.0 Wire Envelope Compatibility | Deserializes checked-in golden v1.0 JSON envelopes and extended v1.1 envelopes with unknown fields (`NFR-017`). |
| `IT-COMP-02` | SQL Server 2019 & 2022 Matrix | Full integration test suite passes on both `mcr.microsoft.com/mssql/server:2019-latest` and `2022-latest` (`NFR-016`). |
| `IT-SEC-01` | Least-Privilege Runtime Execution | Executes full Send, Publish, Consume, Request/Response (static reply endpoint), Delayed Retry, DLQ, and HealthCheck under restricted SQL user with zero DDL permissions (`NFR-009`). |
| `IT-OBS-01` | End-to-End OpenTelemetry Propagation | Verifies consumer `Activity.ParentId` matches producer `Activity.Id` across SQL Server Service Broker queue hop, and counters increment accurately (`FR-040`, `NFR-014`). |

### 4.8 Performance & Soak Tests (`PERF-*`)
- Implemented in Phase 12 via `ServiceBroker.Net.Benchmarks` matching all 7 scenarios in [09 - Concurrency and Performance](09-performance.md#7-performance-testing-methodology) (`NFR-004` through `NFR-008`, `NFR-002`, `NFR-018`).

---

## 5. Quality Gates (CI/CD Pipeline)

Every pull request / phase completion MUST pass:
1. `dotnet build --configuration Release` with zero warnings (`TreatWarningsAsErrors = true`).
2. `dotnet test src/ServiceBroker.Net.Tests` (100% pass, `< 15s`).
3. `dotnet test src/ServiceBroker.Net.IntegrationTests` against SQL Server 2022 container (100% pass).
4. Static grep/analyzer check confirming zero runtime references to `WITH CLEANUP` or `AssemblyQualifiedName` in wire serialization.
5. Line coverage report confirming `>= 80%` across core assemblies.
