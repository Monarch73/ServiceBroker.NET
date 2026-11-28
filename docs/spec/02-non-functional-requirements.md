# 02 - Non-Functional Requirements

**Document ID:** `SPEC-02`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Measurable quality attributes, operational constraints, performance methodology, container hygiene, and platform compatibility targets.

---

## 1. Conventions

- **Requirement IDs:** `NFR-001` through `NFR-022`. Identifiers are permanent and MUST NOT be reused.
- All performance targets state their **explicit benchmark baseline and assumptions**. Numbers MUST NOT be interpreted as guarantees across arbitrary hardware or database schemas.

---

## 2. Reliability

### NFR-001: Zero Message Loss Under Clean or Unclean Process Failure
- **Requirement:** Once a `SEND` or `PUBLISH` call succeeds (SQL Server transaction committed inside `ServiceBroker.Net.Service`), the framework MUST guarantee **0% message loss** across `Client` crashes (`SIGKILL`), `Service` crashes (`SIGKILL`), application restarts, gRPC stream drops, and transient network outages.
- **Verification:** Automated crash-recovery integration/E2E tests kill both `Client` and `Service` worker processes mid-consume across 500 messages; after restart, 100% of committed messages are processed (at-least-once).
- **Mapped Phases:** Phase 3, Phase 4, Phase 5, Phase 8, Phase 9.

### NFR-002: Bounded Conversation Endpoint Footprint
- **Requirement:** Under sustained steady-state traffic (100,000+ sent messages on pooled endpoints), the number of open (`SO`/`CO`/`DI`/`DO`) rows in `sys.conversation_endpoints` per `ServiceBroker.Net.Service` replica MUST remain bounded to `O(Endpoints × DialogPoolSize × 2)` (accounting for active + retiring dialogs during rotation).
- **Verification:** Soak test verifying `sys.conversation_endpoints` count does not grow linearly with message count.
- **Mapped Phases:** Phase 5, Phase 12.

### NFR-003: Automatic Outage Recovery Without Manual Restart
- **Requirement:** Following a SQL Server outage, `ServiceBroker.Net.Service` restart, or network partition of arbitrary duration (tested up to 5 minutes in integration harness), active `Service` SQL workers and `Client` gRPC consume streams MUST automatically recover and resume message consumption within `<= 35 seconds` (bounded by max backoff of 30 seconds + 5s connect) of connectivity returning, without crashing either host.
- **Verification:** Fault-injection integration/E2E tests killing SQL sessions (`KILL <spid>`), restarting SQL Server, and restarting `ServiceBroker.Net.Service` mid-load.
- **Mapped Phases:** Phase 5, Phase 11.

---

## 3. Performance

> **Baseline Assumptions for NFR-004 through NFR-006:**
> - Single SQL Server 2022 Developer/Standard instance on local NVMe SSD (4+ vCPU, 8+ GB RAM), database in `SIMPLE` or `FULL` recovery with fast local transaction log.
> - `ServiceBroker.Net.Service` container and `ServiceBroker.Net.Client` host on the same low-latency LAN (`< 1 ms` RTT between Client, Service, and SQL Server).
> - Payload size: `1 KB` UTF-8 JSON envelope; consumer performs lightweight in-memory work (`< 1 ms` handler time).
> - `RETENTION = OFF` on receive queues; pooled dialogs (`DialogPoolSize = 16`); `ConcurrencyLimit = 8`.

### NFR-004: Point-to-Point End-to-End Latency (Unloaded Queue)
- **Requirement:** Under the baseline environment with an idle queue:
  - **End-to-End Client → Service → SQL → Service → Client:** median (`p50`) send-to-consume-start latency MUST be `<= 20 ms` and `p99` MUST be `<= 75 ms` (using HTTP/2 gRPC streaming + SQL `WAITFOR (RECEIVE)` with zero polling delay).
  - **Internal Service ↔ SQL Server Broker Hop:** median (`p50`) `<= 15 ms` and `p99 <= 50 ms`.
- **Verification:** Performance test suite (`[TestCategory("Performance")]` in `ServiceBroker.Net.Tests`).
- **Mapped Phases:** Phase 3, Phase 4, Phase 5, Phase 12.

### NFR-005: Sustained Throughput
- **Requirement:** Under the baseline environment (Client ↔ Service ↔ SQL Server):
  - Single-message mode (`ReceiveBatchSize = 1`, `ConcurrencyLimit = 8`): sustained end-to-end throughput MUST achieve at least **500 messages/second**.
  - Batched mode (`ReceiveBatchSize = 10`, `ConcurrencyLimit = 8`): sustained end-to-end throughput MUST achieve at least **2,000 messages/second**.
- **Rationale:** These targets reflect realistic SQL Server transaction log commit rates for ACID durability combined with multiplexed HTTP/2 gRPC streaming; higher rates are achievable with faster storage/batching.
- **Verification:** Automated performance suite run against containerized SQL Server + `Service` in Phase 12.
- **Mapped Phases:** Phase 5, Phase 12.

### NFR-006: Framework Serialization & Dispatch Overhead
- **Requirement:** In-process framework overhead per hop (envelope creation, `System.Text.Json` serialization/deserialization, Protobuf framing, DI scope creation, filter pipeline dispatch) MUST average `< 0.5 ms` per 1 KB message and allocate `< 8 KB` per message on the managed heap (excluding user consumer allocations).
- **Verification:** Micro-benchmark tests (`[TestCategory("Performance")]` with BenchmarkDotNet `MemoryDiagnoser`).
- **Mapped Phases:** Phase 3, Phase 4, Phase 12.

---

## 4. Scalability

### NFR-007: Horizontal Scale-Out (`Service` & `Client` Tiers)
- **Requirement:** Scaling from 1 to 4 independent `Client` consumer hosts (across 1 or multiple `ServiceBroker.Net.Service` replicas) consuming from a single queue (with `DialogPoolSize >= 32` and non-skewed partition keys) MUST yield at least a `2.5x` throughput increase when consumer processing is CPU-bound or external-I/O-bound (e.g., 10 ms simulated consumer latency).
- **Verification:** Multi-host integration/performance test.
- **Mapped Phases:** Phase 5, Phase 12.

### NFR-008: Idle Queue Database Overhead
- **Requirement:** An idle receive endpoint in `ServiceBroker.Net.Service` with `ConcurrencyLimit = 8` (active client credits) and default `ReceiveWaitTimeout = 5000 ms` MUST generate no more than `1.6` SQL round-trips/second (`ConcurrencyLimit / 5s`) and `< 0.5%` SQL Server CPU utilization while awaiting messages; when zero clients are connected for an endpoint, SQL receive round-trips MUST drop to `0/sec`.
- **Verification:** SQL Server DMV / Extended Events verification under idle load.
- **Mapped Phases:** Phase 3, Phase 5, Phase 12.

---

## 5. Security

### NFR-009: Zero Client SQL Privileges & Runtime Least-Privilege Separation
- **Requirement:**
  - `ServiceBroker.Net.Client` hosts MUST require **zero SQL Server credentials, permissions, or network access** (communicating exclusively with `ServiceBroker.Net.Service` over gRPC).
  - When `ServiceBroker.Net.Service` runs with `ProvisioningMode = ValidateOnly` or `None`, its SQL Server database principal MUST function with **zero DDL permissions** (`CREATE QUEUE`, `CREATE SERVICE`, `ALTER ANY QUEUE`, `ALTER ANY SERVICE`, `db_ddladmin`, `db_owner` NOT required). Only `SEND ON SERVICE`, `RECEIVE ON QUEUE`, `VIEW DEFINITION` (if `ValidateOnly`), and DML (`SELECT`/`INSERT`/`UPDATE`/`DELETE`) on framework metadata tables in the `[sb]` schema are required.
- **Verification:** Integration/E2E test executing full send, publish, consume, request/response (static reply endpoint), retry, and DLQ lifecycle with `Service` authenticated as a restricted least-privilege SQL login (zero DDL rights).
- **Mapped Phases:** Phase 2, Phase 4, Phase 10, Phase 12.

### NFR-010: SQL Injection & Identifier Safety
- **Requirement:** All dynamic values in `ServiceBroker.Net.Service` and `ServiceBroker.Net.TestBench` MUST be passed via typed `SqlParameter` bindings. All T-SQL identifiers (schema names, queue names, service names, message type names, contract names) MUST be strictly validated against an explicit allowlist regex and bracket-escaped (`QUOTENAME`-equivalent escaping) prior to SQL construction.
- **Verification:** Unit tests with adversarial names (`]; DROP TABLE dbo.Orders; --`) verify rejection at configuration/registration time and safe escaping.
- **Mapped Phases:** Phase 1, Phase 2, Phase 3, Phase 12.

### NFR-011: Credential & Payload Confidentiality in Diagnostics & WebUI
- **Requirement:** Framework logs, exception messages, OpenTelemetry tags, health check outputs, Management REST API responses, and the unauthenticated Monitoring WebUI MUST NEVER contain SQL connection string passwords, authentication tokens, or raw message payloads by default. Payload inspection in logs (`LogMessagePayloads`) or in the Management API / WebUI (`EnablePayloadInspection`) MUST default to `false` and require explicit opt-in configuration (logging a startup Warning outside `Development`).
- **Verification:** Automated unit and API tests inspecting captured log events, exceptions, `Activity` tags, and Management API/WebUI responses for scrubbed secrets and redacted payloads by default.
- **Mapped Phases:** Phase 10, Phase 11, Phase 12.

---

## 6. Maintainability

### NFR-012: Strict Compiler & Static Analysis Hygiene
- **Requirement:** All production projects (`Abstractions`, `Client`, `Service`) and `TestBench` MUST compile with `<Nullable>enable</Nullable>`, `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>`, `<AnalysisLevel>latest-recommended</AnalysisLevel>`, and XML documentation comments on all public APIs (`GenerateDocumentationFile=true` on NuGet packages `Abstractions` and `Client`).
- **Verification:** CI build gate (`dotnet build --configuration Release`).
- **Mapped Phases:** Phase 1 (enforced across all phases).

### NFR-013: Code Coverage & Deterministic Test Suite
- **Requirement:** Unit tests (`dotnet test --filter TestCategory=Unit` in `ServiceBroker.Net.Tests`) MUST execute in `< 15 seconds` with zero external Docker/SQL dependencies. Core assemblies (`ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, and `ServiceBroker.Net.Service` core engine) MUST maintain `>= 80%` line coverage across unit + integration + E2E suites.
- **Verification:** `dotnet test` with coverage collection in CI.
- **Mapped Phases:** Phase 1 (enforced across all phases).

---

## 7. Observability

### NFR-014: OpenTelemetry Semantic Convention Compliance
- **Requirement:** Emitted `Activity` spans on both `Client` and `Service` MUST conform to OpenTelemetry Messaging Semantic Conventions (`messaging.system = "mssql.service_broker"`, `messaging.operation.type`, `messaging.destination.name`, `messaging.message.id`, `messaging.message.conversation_id`) and propagate W3C Trace Context (`traceparent`, `tracestate`) seamlessly across both gRPC and SQL Service Broker hops.
- **Verification:** Unit and integration/E2E tests asserting span tags, links/parents, and W3C propagation using `ActivityListener`.
- **Mapped Phases:** Phase 10.

### NFR-015: Zero-Allocation Logging on Disabled Log Levels
- **Requirement:** All hot-path logging (per-message send, publish, gRPC stream dispatch, receive, consume, ack/nack) MUST use `[LoggerMessage]` source-generated methods to prevent boxing and string allocation when the log level is disabled.
- **Verification:** Code analysis / review gate in Phase 10.
- **Mapped Phases:** Phase 10.

---

## 8. Compatibility

### NFR-016: Platform Support Boundaries & SQL Server Compatibility
- **Requirement:** All generated T-SQL in `ServiceBroker.Net.Service` MUST be compatible with SQL Server 2019, SQL Server 2022, SQL Server 2025 (both Windows and Linux hosts), and Azure SQL Managed Instance (`EngineEdition IN (2, 3, 4, 8)`) without relying on engine-specific trace flags, MSDTC, SQLCLR, or undocumented system procedures. Unsupported platforms—specifically Azure SQL Database Single DB / Elastic Pool (`EngineEdition = 5`)—MUST be explicitly rejected at startup rather than failing with obscure DDL errors.
- **Verification:** Integration test suite run against SQL Server 2019 and SQL Server 2022 Linux container images in CI; unit tests verifying `EngineEdition` allowlist (`2, 3, 4, 8`) and rejection of `5, 6, 9, 11`.
- **Mapped Phases:** Phase 2, Phase 12.

### NFR-017: Wire Protocol Backward Compatibility
- **Requirement:** Within major protocol version `v1` (both canonical JSON `MessageEnvelope` and Protobuf `servicebroker.v1`), new optional fields or headers MUST be additive and ignorable by older `v1.x` clients and service replicas, enabling rolling zero-downtime deployments across application and broker versions.
- **Verification:** Compatibility test suite deserializing golden v1.0 JSON envelopes alongside extended v1.x envelopes and validating additive Protobuf schema rules.
- **Mapped Phases:** Phase 3, Phase 4, Phase 12.

---

## 9. Resource Consumption

### NFR-018: Connection Pool Discipline & Memory Bounds
- **Requirement:**
  - Inside `ServiceBroker.Net.Service`, each active SQL receive worker holds at most **1 dedicated open `SqlConnection`** while waiting/processing; producer `SEND` operations acquire and immediately return pooled connections.
  - `ServiceBroker.Net.Service` MUST document and validate that `Max Pool Size` in its SQL connection string exceeds configured maximum concurrent SQL receive workers plus producer headroom (emitting a startup warning at `> 70%` and failing fast at `>= 100%`).
  - Maximum allowed single message payload size MUST be configurable (`MaxMessageSizeBytes`, default `4 MiB`) and enforced consistently on both `Client` gRPC message limits and `Service` serialization/SQL send boundaries.
- **Verification:** Unit tests for connection pool guardrails and payload size limit enforcement; soak tests verifying flat Gen2 heap memory over 100k messages.
- **Mapped Phases:** Phase 3, Phase 4, Phase 5, Phase 12.

---

## 10. Operational & Container Requirements

### NFR-019: Graceful Shutdown SLA
- **Requirement:** Upon receiving `SIGTERM` / `IHostApplicationLifetime.ApplicationStopping`, idle `Client` consume streams and idle `Service` `WAITFOR (RECEIVE)` loops MUST terminate within `<= 2 seconds`, and active workers/consumers MUST respect `ShutdownTimeout` (default `30 seconds`) before forcefully aborting hung consumers and rolling back uncommitted SQL transactions cleanly.
- **Verification:** Integration/E2E test verifying graceful drain and forced abort timeout behavior on both `Client` and `Service`.
- **Mapped Phases:** Phase 4.

### NFR-020: Deterministic Offline Deployment Scripts
- **Requirement:** `ServiceBroker.Net.Service`'s Management API (`GET /api/v1/topology/script`) and Monitoring WebUI script export MUST generate valid, idempotent, human-readable T-SQL scripts containing no hardcoded environment credentials, runnable repeatedly against any target SQL Server database with zero side effects on subsequent runs.
- **Verification:** Automated test executing exported script twice consecutively against a fresh SQL Server database and asserting identical catalog state (`IT-TOPO-04`).
- **Mapped Phases:** Phase 2, Phase 11.

### NFR-021: Container Image Hygiene, Non-Root Linux Execution & External SQL Portability
- **Requirement:**
  - `ServiceBroker.Net.Service` and `ServiceBroker.Net.TestBench` MUST build as multi-stage ASP.NET Core `.NET 11` Linux container images (`linux/amd64`, `linux/arm64`) running under a **non-root** user account (`USER $APP_UID`).
  - `ServiceBroker.Net.Service` MUST expose `/health/live` and `/health/ready` HTTP endpoints and MUST support binding the gRPC Client listener and the HTTP WebUI/Management listener on independent configurable ports.
  - `ServiceBroker.Net.Service` MUST operate identically against either the optional bundled MSSQL Compose container or any external SQL Server / Azure SQL MI instance configured via environment variables.
- **Verification:** Container smoke tests verifying non-root UID, separate gRPC/HTTP port bindings, `/health/ready` probe, and connectivity against external SQL Server.
- **Mapped Phases:** Phase 1, Phase 11, Phase 12.

### NFR-022: TestBench & MCP Non-Production Isolation & Destructive-Action Guards
- **Requirement:**
  - `ServiceBroker.Net.TestBench` MUST NEVER be referenced by or bundled into the `ServiceBroker.Net.Service`, `ServiceBroker.Net.Client`, or `ServiceBroker.Net.Abstractions` deliverables.
  - Destructive TestBench REST endpoints and MCP tools (database reset, `SET NEW_BROKER`, `KILL <spid>`, forced queue disablement) MUST require explicit safety confirmation (target database name matching configured `AllowedTestDatabasePrefix`, default `sb_test_`, or explicit `TestBench:AllowDestructiveOperations = true` override) so AI agents or misconfigured test runs cannot harm non-test databases.
- **Verification:** Unit tests verifying project reference graph isolation and destructive-guard rejection on non-test database names.
- **Mapped Phases:** Phase 11, Phase 12.
