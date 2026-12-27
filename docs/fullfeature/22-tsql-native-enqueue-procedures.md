# 22 — T-SQL Native Publish & Send Bridge (`[sb].[sp_Send]` & `[sb].[sp_Publish]`)

| Field | Value |
| :--- | :--- |
| **Status** | **Done** (see [`./22/README.md`](./22/README.md)) |
| **Priority** | **#22** (`v6.x` Adoption & Ecosystem) |
| **Estimated Adoption Multiplier** | **8 / 10** — A unique capability no external broker can match natively: lets legacy SQL Server monoliths, ERP stored procedures, triggers, and ETL jobs emit ACID events directly into `.NET 10` gRPC consumers and Sagas with zero polling tables and zero separate CDC infrastructure. |
| **Relative Effort** | `S` |
| **Target Projects / Packages** | `ServiceBroker.Net.Service` (`Topology`, `Persistence`, `Management`, `Configuration`), `docs/`. |
| **Dependencies** | None (uses canonical v1.0 `MessageEnvelope` JSON and `[sb].[Subscriptions]`; forward-compatible with [`11-routing-keys-topic-and-header-routing.md`](./11-routing-keys-topic-and-header-routing.md) via optional `@RoutingKey`). |
| **Breaking-Change Risk** | Platform Baseline Change (drops SQL Server 2019; requires SQL Server 2022+ / Azure SQL MI with `COMPATIBILITY_LEVEL >= 160`). Additive on `.NET` packages (Schema v5 DDL, dedicated initiator queue/service, stored procedures, least-privilege `sb_sql_producer` grants; zero C# client or proto changes). |

---

## 1. Problem & Ecosystem Adoption Gap

Enterprise SQL Server estates frequently contain legacy monoliths, ERP stored procedures, triggers, and batch ETL jobs that write directly to SQL Server tables. Today, publishing typed domain events from those database workloads into modern `.NET` microservices requires either:
- Building brittle custom outbox polling tables and polling workers, or
- Operating a separate database CDC/polling bridge cluster with its own runtime, connectors, and operational runbooks.

Because **ServiceBroker.NET** already transports canonical UTF-8 JSON `MessageEnvelope` v1.0 payloads over native SQL Server Service Broker queues, T-SQL callers can enqueue valid messages **directly inside their own SQL transaction** — gaining zero-polling, transactional atomicity that no external message broker can replicate natively.

---

## 2. Architecture & SQL Service Broker Design

### 2.1 Stored Procedures
- **`[sb].[sp_Send]`** — Point-to-point send to a provisioned endpoint:
  - Parameters: `@TargetEndpoint nvarchar(128)`, `@MessageType nvarchar(256)`, `@PayloadJson nvarchar(max)`, `@MessageId uniqueidentifier = NULL OUTPUT`, `@CorrelationId uniqueidentifier = NULL`, `@PartitionKey nvarchar(256) = NULL`, `@HeadersJson nvarchar(max) = NULL`, `@TimeToLiveSeconds int = NULL`, `@SourceEndpoint nvarchar(128) = N'tsql'`, `@RoutingKey nvarchar(256) = NULL`, `@CausationId uniqueidentifier = NULL`, `@ConversationId uniqueidentifier = NULL`.
- **`[sb].[sp_Publish]`** — Fan-out publish resolving active matching subscribers from `[sb].[Subscriptions]`:
  - Parameters: `@MessageType nvarchar(256)`, `@PayloadJson nvarchar(max)`, `@MessageId uniqueidentifier = NULL OUTPUT`, `@CorrelationId uniqueidentifier = NULL`, `@PartitionKey nvarchar(256) = NULL`, `@HeadersJson nvarchar(max) = NULL`, `@TimeToLiveSeconds int = NULL`, `@SourceEndpoint nvarchar(128) = N'tsql'`, `@RoutingKey nvarchar(256) = NULL`, `@MatchedSubscribers int = NULL OUTPUT`, `@CausationId uniqueidentifier = NULL`, `@ConversationId uniqueidentifier = NULL`.

### 2.2 Canonical `MessageEnvelope` v1.0 Construction (SQL Server 2022+)
- Strict input validation (raises explicit `THROW 51xxx` errors on violation):
  - `@MessageType` must be non-empty and begin with `urn:`.
  - `ISJSON(@PayloadJson) = 1` (reject malformed or scalar non-JSON inputs).
  - Optional `@HeadersJson` validated with `ISJSON(@HeadersJson, OBJECT) = 1`, `OPENJSON` string/length (`DATALENGTH / 2`) guards, and reserved `sb-*` header rejection.
  - Serialized UTF-8 envelope byte length validated against configured maximum message size.
- Uses SQL Server 2022+ native **`JSON_OBJECT(... ABSENT ON NULL)`**, **`JSON_ARRAY`**, **`JSON_QUERY`**, and **`JSON_MODIFY`** (eliminating string concatenation and JSON-injection bugs) and converts via a `VARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC_UTF8` table variable to UTF-8 `VARBINARY(MAX)` matching `MessageEnvelope` v1.0 byte-for-byte:
  - `envelopeVersion: "1.0"`, `messageId`, `messageType`, `messageTypes`, `schemaVersion`, `correlationId`, optional `causationId`, optional `conversationId`, `sentAt`, optional `expiresAt`, `sourceService`, optional `destinationService` (`sp_Send` only), `contentType`, `headers` (merging caller headers with `sb-source = "tsql"`, `sb-message-kind`, optional `sb-partition-key`, and optional `sb-routing-key`), and `payload`.

### 2.3 Safe Dialog Lifecycle (Zero Fire-and-Forget Anti-Pattern)
- **Strictly forbids** `BEGIN DIALOG ...; SEND ...; END CONVERSATION ...;` fire-and-forget (which suppresses target errors and silently drops messages).
- Uses a dedicated initiator service `//servicebroker.net/services/system/tsql-initiator` backed by `[sb].[q_tsql_initiator]` and a read-only hot-path pooled dialog table `[sb].[TSqlDialogPool]` (keyed by `([TargetService], [SlotIndex])`, 16 slots, no per-message `MessageCount` updates).
- `TSqlInitiatorCleanerWorker` drains `EndDialog` / `Error` system messages from `[sb].[q_tsql_initiator]`, rotates expired slots via two-transaction handoff (`EventId 4015`/`4016`), and executes clean `END CONVERSATION @handle` (never `WITH CLEANUP`), preventing `sys.conversation_endpoints` leaks across millions of calls.

### 2.4 Caller Transaction Atomicity
- Both stored procedures execute `SEND ON CONVERSATION` directly inside the caller's ambient SQL transaction (without issuing `BEGIN TRAN` / `COMMIT` / `ROLLBACK`).
- When an ERP stored procedure or trigger inserts a row and calls `EXEC sb.sp_Publish`:
  - **`COMMIT`** → table row and broker message(s) become visible atomically.
  - **`ROLLBACK`** → zero messages are dispatched to `.NET` consumers.

### 2.5 Least-Privilege Security (`sb_sql_producer` Role)
- `TopologyScriptGenerator` emits an optional **`sb_sql_producer`** database role granted **only**:
  - `EXECUTE` on `[sb].[sp_Send]` and `[sb].[sp_Publish]` (implemented with `WITH EXECUTE AS` module signing or explicit minimal `SEND` / `SELECT` on `[sb].[Subscriptions]` as appropriate — zero DDL, zero `RECEIVE`, zero access to application tables).
- Allows DBAs to onboard legacy jobs/ERP logins safely without granting `sb_service_runtime` or `db_owner` privileges.

---

## 3. Ordered Implementation Waves

1. **Wave 1 — T-SQL Procedures, Initiator Queue & Schema DDL (`Service/Topology`):**
   - Author deterministic idempotent DDL for `[sb].[q_tsql_initiator]`, initiator service, `[sb].[TSqlDialogPool]`, `[sb].[sp_Send]`, `[sb].[sp_Publish]`, and `sb_sql_producer` role grants in `TopologyProvisioner` and `TopologyScriptGenerator`.
   - Add read-only catalog checks in `ValidateOnly` mode.
2. **Wave 2 — Initiator Cleanup & Diagnostics (`Service/Broker` & `Management`):**
   - Add lightweight background drain for `[sb].[q_tsql_initiator]` (`EndDialog` / `Error` logging and clean `END CONVERSATION`).
   - Surface optional initiator queue depth and `tsql` source metrics in diagnostics overview (`PipelineOverviewDto`).
3. **Wave 3 — Real SQL Server Integration & Atomicity Tests:**
   - Verify full T-SQL → `.NET 10` gRPC `IConsumer<T>` round-trip, `COMMIT` vs. `ROLLBACK` atomicity, input validation errors, `sb_sql_producer` least-privilege execution, and 1,000-call zero-leak dialog pool test.
4. **Wave 4 — Docs, DBA Runbook & Dual Review:**
   - Add copy-pasteable ERP/trigger/ETL usage examples to `docs/developer-guide.md` and `sb_sql_producer` onboarding instructions to `docs/operations-runbook.md`.
   - Run full deterministic gate + parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` reviews.

---

## 4. Risks & Guardrails

- **Fire-and-Forget Dialog Leaks:** Never end initiator conversations immediately after `SEND`; always drain system messages via `[sb].[q_tsql_initiator]`.
- **SQL Server Version Requirement:** `JSON_OBJECT` requires SQL Server 2022+ (`16.x`) or Azure SQL Managed Instance; document explicitly and validate compatibility level during provisioning.
- **Trigger Performance:** Triggers should keep payloads compact and avoid looping over large multi-row `inserted` sets synchronously without considering batching or setting-based calls.
- **JSON Injection & UTF-8 Safety:** Never concatenate raw JSON strings; always validate with `ISJSON` and assemble via `JSON_OBJECT` / `JSON_QUERY` before UTF-8 `varbinary(max)` conversion.
- **Zero-DDL Production Parity:** `ValidateOnly` never executes DDL; `TopologyScriptGenerator` outputs the complete reviewed script including `sb_sql_producer` grants.
- **Role Isolation:** `sb_sql_producer` must never hold `RECEIVE`, `ALTER`, `CREATE`, or arbitrary queue privileges.

---

## 5. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | `TopologyScriptGenerator` emits deterministic idempotent DDL + `sb_sql_producer` grants; `ValidateOnly` detects missing stored procedures or initiator queue; envelope schema compatibility tests. |
| **Integration (SQL Server)** | `BEGIN TRAN` + `INSERT` + `EXEC sb.sp_Publish` + `COMMIT` delivers typed event to real `.NET 10` gRPC `IConsumer<T>`; `ROLLBACK` delivers `0` messages; `sp_Send` respects `PartitionKey` and `TimeToLiveSeconds`; malformed JSON / non-URN `@MessageType` / oversized payload throw explicit errors; 1,000 sequential calls leave zero leaked `CLOSED`/`ERROR` rows in `sys.conversation_endpoints`; least-privilege `sb_sql_producer` user succeeds with zero DDL/RECEIVE permissions. |
