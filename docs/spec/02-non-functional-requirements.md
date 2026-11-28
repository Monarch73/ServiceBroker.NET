# 02 - Non-Functional Requirements

**Document ID:** `SPEC-02`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Measurable quality attributes, operational constraints, performance methodology, and platform compatibility targets.

---

## 1. Conventions

- **Requirement IDs:** `NFR-001` through `NFR-020`.
- All performance targets state their **explicit benchmark baseline and assumptions**. Numbers MUST NOT be interpreted as guarantees across arbitrary hardware or database schemas.

---

## 2. Reliability

### NFR-001: Zero Message Loss Under Clean or Unclean Process Failure
- **Requirement:** Once a `SEND` or `PUBLISH` transaction commits in SQL Server, the framework MUST guarantee **0% message loss** across worker process crashes (`SIGKILL` / power loss), application restarts, and transient network drops.
- **Verification:** Automated crash-recovery integration test kills a worker process mid-consume across 500 messages; after restart, 100% of committed messages are processed (at-least-once).
- **Mapped Phases:** Phase 3, Phase 5, Phase 9.

### NFR-002: Bounded Conversation Endpoint Footprint
- **Requirement:** Under sustained steady-state traffic (100,000+ sent messages on pooled endpoints), the number of open (`SO`/`CO`/`DI`/`DO`) rows in `sys.conversation_endpoints` for a single application instance MUST remain bounded to `O(Endpoints × DialogPoolSize × 2)` (accounting for active + retiring dialogs during rotation).
- **Verification:** Soak test verifying `sys.conversation_endpoints` count does not grow linearly with message count.
- **Mapped Phases:** Phase 5.

### NFR-003: Automatic Outage Recovery Without Manual Restart
- **Requirement:** Following a SQL Server outage or network partition of arbitrary duration (tested up to 5 minutes in integration harness), active receive workers MUST automatically resume message consumption within `<= 35 seconds` (bounded by max backoff of 30 seconds + 5s connect) of SQL Server becoming reachable, without crashing the host.
- **Verification:** Fault-injection integration test pausing/restarting SQL Server container mid-load.
- **Mapped Phases:** Phase 5.

---

## 3. Performance

> **Baseline Assumptions for NFR-004 through NFR-006:**
> - Single SQL Server 2022 Developer/Standard instance on local NVMe SSD (4+ vCPU, 8+ GB RAM), database in `SIMPLE` or `FULL` recovery with fast local transaction log.
> - .NET 10 worker host on the same low-latency LAN (`< 1 ms` RTT to SQL Server).
> - Payload size: `1 KB` UTF-8 JSON envelope; consumer performs lightweight in-memory or single-row indexed SQL work (`< 1 ms` handler time).
> - `RETENTION = OFF` on receive queues; pooled dialogs (`DialogPoolSize = 16`); `ConcurrencyLimit = 8`.

### NFR-004: Point-to-Point End-to-End Latency (Unloaded Queue)
- **Requirement:** Under the baseline environment with an idle queue, median (`p50`) send-to-consume-start latency MUST be `<= 15 ms` and `p99` MUST be `<= 50 ms` (using `WAITFOR (RECEIVE)` with zero polling delay).
- **Verification:** BenchmarkDotNet / latency harness in `ServiceBroker.Net.Benchmarks`.
- **Mapped Phases:** Phase 3, Phase 5, Phase 12.

### NFR-005: Sustained Throughput
- **Requirement:** Under the baseline environment:
  - Single-message mode (`ReceiveBatchSize = 1`, `ConcurrencyLimit = 8`): sustained end-to-end throughput MUST achieve at least **500 messages/second**.
  - Batched mode (`ReceiveBatchSize = 10`, `ConcurrencyLimit = 8`): sustained end-to-end throughput MUST achieve at least **2,000 messages/second**.
- **Rationale:** These targets reflect realistic SQL Server transaction log commit rates for ACID durability without sacrificing correctness; higher rates are achievable with faster storage/batching.
- **Verification:** Automated benchmark suite run against containerized SQL Server in Phase 12.
- **Mapped Phases:** Phase 5, Phase 12.

### NFR-006: Framework Serialization & Dispatch Overhead
- **Requirement:** In-process framework overhead (envelope creation, `System.Text.Json` serialization/deserialization, DI scope creation, filter pipeline dispatch) MUST average `< 0.5 ms` per 1 KB message and allocate `< 8 KB` per message on the managed heap (excluding user consumer allocations).
- **Verification:** BenchmarkDotNet micro-benchmarks with `MemoryDiagnoser`.
- **Mapped Phases:** Phase 3, Phase 4, Phase 12.

---

## 4. Scalability

### NFR-007: Horizontal Worker Scale-Out
- **Requirement:** Scaling from 1 to 4 independent worker host instances consuming from a single queue (with `DialogPoolSize >= 32` and non-skewed partition keys) MUST yield at least a `2.5x` throughput increase when consumer processing is CPU-bound or external-I/O-bound (e.g., 10 ms simulated consumer latency).
- **Verification:** Multi-host integration benchmark test.
- **Mapped Phases:** Phase 5, Phase 12.

### NFR-008: Idle Queue Database Overhead
- **Requirement:** An idle receive endpoint with `ConcurrencyLimit = 8` and default `ReceiveWaitTimeout = 5000 ms` MUST generate no more than `1.6` SQL round-trips/second (`ConcurrencyLimit / 5s`) and `< 0.5%` SQL Server CPU utilization while awaiting messages.
- **Verification:** SQL Server DMV / Extended Events verification under idle load.
- **Mapped Phases:** Phase 3, Phase 5, Phase 12.

---

## 5. Security

### NFR-009: Runtime Least-Privilege Separation
- **Requirement:** When `ProvisioningMode = ValidateOnly` or `None`, the runtime SQL Server database principal MUST function with **zero DDL permissions** (`CREATE QUEUE`, `CREATE SERVICE`, `ALTER ANY QUEUE`, `ALTER ANY SERVICE`, `db_ddladmin`, `db_owner` NOT required). Only `SEND ON SERVICE`, `RECEIVE ON QUEUE`, `VIEW DEFINITION` (if `ValidateOnly`), and DML (`SELECT`/`INSERT`/`UPDATE`/`DELETE`) on framework metadata tables in the `[sb]` schema are required.
- **Verification:** Integration test executing full send, publish, consume, request/response, retry, and DLQ lifecycle under a restricted SQL login with strictly granted least-privilege permissions.
- **Mapped Phases:** Phase 2, Phase 10, Phase 12.

### NFR-010: SQL Injection & Identifier Safety
- **Requirement:** All dynamic values MUST be passed via typed `SqlParameter` bindings. All T-SQL identifiers (schema names, queue names, service names, message type names, contract names) MUST be strictly validated against an explicit allowlist regex and bracket-escaped (`QUOTENAME`-equivalent escaping) prior to SQL construction.
- **Verification:** Unit tests with adversarial names (`]; DROP TABLE dbo.Orders; --`) verify rejection at configuration time and safe escaping.
- **Mapped Phases:** Phase 2, Phase 3, Phase 12.

### NFR-011: Credential & Payload Confidentiality in Diagnostics
- **Requirement:** Framework logs, exception messages, OpenTelemetry tags, and health check outputs MUST NEVER contain SQL connection string passwords, authentication tokens, or raw message payloads by default.
- **Verification:** Automated unit tests inspecting captured log events, exceptions, and `Activity` tags for scrubbed secrets and absent payloads.
- **Mapped Phases:** Phase 10, Phase 12.

---

## 6. Maintainability

### NFR-012: Strict Compiler & Static Analysis Hygiene
- **Requirement:** All production projects MUST compile with `<Nullable>enable</Nullable>`, `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>`, `<AnalysisLevel>latest-recommended</AnalysisLevel>`, and XML documentation comments on all public APIs (`GenerateDocumentationFile=true`).
- **Verification:** CI build gate (`dotnet build --configuration Release`).
- **Mapped Phases:** Phase 1 (enforced across all phases).

### NFR-013: Code Coverage & Deterministic Test Suite
- **Requirement:** Unit tests MUST execute in `< 15 seconds` with zero external dependencies. Core transport, serialization, retry, and pipeline assemblies MUST maintain `>= 80%` line coverage across unit + integration test suites.
- **Verification:** `dotnet test` with coverage collection in CI.
- **Mapped Phases:** Phase 1 (enforced across all phases).

---

## 7. Observability

### NFR-014: OpenTelemetry Semantic Convention Compliance
- **Requirement:** Emitted `Activity` spans MUST conform to OpenTelemetry Messaging Semantic Conventions (`messaging.system = "mssql.service_broker"`, `messaging.operation.type`, `messaging.destination.name`, `messaging.message.id`, `messaging.message.conversation_id`) and propagate W3C Trace Context (`traceparent`, `tracestate`).
- **Verification:** Unit and integration tests asserting span tags, links/parents, and W3C propagation using `ActivityListener`.
- **Mapped Phases:** Phase 10.

### NFR-015: Zero-Allocation Logging on Disabled Log Levels
- **Requirement:** All hot-path logging (per-message send, publish, receive, consume) MUST use `[LoggerMessage]` source-generated methods to prevent boxing and string allocation when the log level is disabled.
- **Verification:** Code analysis / review gate in Phase 10.
- **Mapped Phases:** Phase 10.

---

## 8. Compatibility

### NFR-016: Platform Support Boundaries & SQL Server Compatibility
- **Requirement:** All generated T-SQL MUST be compatible with SQL Server 2019, SQL Server 2022, SQL Server 2025 (both Windows and Linux hosts), and Azure SQL Managed Instance (`EngineEdition IN (2, 3, 4, 8)`) without relying on engine-specific trace flags, MSDTC, SQLCLR, or undocumented system procedures. Unsupported platforms—specifically Azure SQL Database Single DB / Elastic Pool (`EngineEdition = 5`)—MUST be explicitly rejected at startup rather than failing with obscure DDL errors.
- **Verification:** Integration test suite run against SQL Server 2019 and SQL Server 2022 Linux container images in CI; unit tests verifying `EngineEdition` allowlist (`2, 3, 4, 8`) and rejection of `5, 6, 9, 11`.
- **Mapped Phases:** Phase 2, Phase 12.

### NFR-017: Wire Protocol Backward Compatibility
- **Requirement:** Within major protocol version `v1`, new optional envelope headers or fields MUST be additive and ignorable by older `v1.x` consumers, enabling rolling zero-downtime deployments across application versions.
- **Verification:** Compatibility test suite deserializing golden v1.0 JSON envelopes alongside extended v1.x envelopes.
- **Mapped Phases:** Phase 3, Phase 12.

---

## 9. Resource Consumption

### NFR-018: Connection Pool Discipline & Memory Bounds
- **Requirement:**
  - Each active receive worker holds at most **1 dedicated open `SqlConnection`** while waiting/processing; producers acquire and immediately return pooled connections per `SEND` (unless enlisted in an application-managed connection/transaction).
  - The framework MUST document and validate that `Max Pool Size` in the SQL connection string exceeds total `SUM(ConcurrencyLimit)` across all configured endpoints plus producer headroom (emitting a startup warning if `ConcurrencyLimit` approaches default `Max Pool Size = 100`).
  - Maximum allowed single message payload size MUST be configurable (`MaxMessageSizeBytes`, default `4 MB`) to prevent accidental multi-hundred-megabyte memory spikes despite SQL Server's 2 GB `varbinary(max)` limit.
- **Verification:** Unit tests for connection pool warning and payload size limit enforcement; soak tests verifying flat Gen2 heap memory over 100k messages.
- **Mapped Phases:** Phase 3, Phase 5, Phase 12.

---

## 10. Operational Requirements

### NFR-019: Graceful Shutdown SLA
- **Requirement:** Upon receiving `SIGTERM` / `IHostApplicationLifetime.ApplicationStopping`, idle receive loops MUST terminate within `<= 2 seconds`, and active workers MUST respect `ShutdownTimeout` (default `30 seconds`) before forcefully aborting hung consumers.
- **Verification:** Integration test verifying graceful drain and forced abort timeout behavior.
- **Mapped Phases:** Phase 4.

### NFR-020: Deterministic Offline Deployment Scripts
- **Requirement:** `servicebroker-cli script` MUST generate valid, idempotent, human-readable T-SQL scripts containing no hardcoded environment credentials, runnable repeatedly against any target SQL Server database with zero side effects on subsequent runs.
- **Verification:** Automated test executing generated script twice consecutively against a fresh SQL Server database and asserting identical catalog state.
- **Mapped Phases:** Phase 11.
