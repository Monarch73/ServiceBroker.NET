# Feature 22 Specification & Execution Plan: T-SQL Native Publish & Send Bridge (`[sb].[sp_Send]` & `[sb].[sp_Publish]`) + Official Drop of SQL Server 2019 Support

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/22-tsql-native-enqueue-procedures.md`](../22-tsql-native-enqueue-procedures.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Supported SQL Server Floor (Breaking Platform Baseline Change):** **SQL Server 2022+ (`ProductMajorVersion >= 16`) and Azure SQL Managed Instance (`EngineEdition = 8`)**, with database **`COMPATIBILITY_LEVEL >= 160`**. SQL Server 2019 (`ProductMajorVersion = 15`) support is officially dropped.
- **Wire / NuGet Compatibility:** **Strictly Additive** on `.NET` packages (`ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, etc. — zero gRPC proto changes, zero client SDK breaking changes, passes `EnablePackageValidation`). Schema bumps cleanly from **v4 -> v5** (`LibraryVersion = "2.4.0"`).
- **Legal / Trademark Safety:** Zero third-party broker, scheduler, or CDC brand names anywhere in C# code, T-SQL, XML docs, UI, or documentation.
- **Line Endings & Style:** UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, full XML docs on all `public` APIs.

---

## 1. Goal & Scope

Deliver a **zero-polling, transactional T-SQL native publish & send bridge** (`[sb].[sp_Send]` and `[sb].[sp_Publish]`) allowing SQL Server stored procedures, triggers, ERP workloads, and ETL jobs to enqueue canonical v1.0 UTF-8 JSON `MessageEnvelope` messages directly into `.NET 10` gRPC consumers inside the caller's ambient SQL transaction — while cleanly dropping SQL Server 2019 support to leverage SQL Server 2022+ native JSON construction (`JSON_OBJECT`, `JSON_ARRAY`, `ISJSON(..., OBJECT)`) with zero string concatenation.

### In Scope
- **Official SQL Server 2019 Removal & Platform Floor Enforcement:**
  - Enforce `ProductMajorVersion >= 16` for on-prem/IaaS editions (`EngineEdition IN (2, 3, 4)`), exempt Azure SQL Managed Instance (`EngineEdition = 8`, whose `SERVERPROPERTY('ProductMajorVersion')` reports cloud V12 `12`) from the `ProductMajorVersion` check, and enforce `sys.databases.compatibility_level >= 160` across **all** supported editions (`2, 3, 4, 8`).
  - Remove the SQL Server 2019 Testcontainers integration test (`CoreMessagingLifecycleSucceedsOnSqlServer2019CompatibilityMatrix`) and replace it with a fast `COMPATIBILITY_LEVEL = 150` fail-fast test on SQL Server 2022.
  - Update all active SQL Server 2019 references across code, tests, Helm README, package READMEs, `README.md`, and docs.
- **Schema v5 Topology, Stored Procedures & Least-Privilege `sb_sql_producer` Grants (`Service/Topology`):**
  - Bump `TopologyModel.CurrentSchemaVersion` from `4` to `5` (`LibraryVersion = "2.4.0"`).
  - Add dedicated initiator queue `[sb].[q_tsql_initiator]`, initiator service `//servicebroker.net/services/system/tsql-initiator` (bound to existing `//servicebroker.net/v1/contracts/messaging`), pool table `[sb].[TSqlDialogPool]`, and stored procedures `[sb].[sp_Send]` and `[sb].[sp_Publish]`.
  - Guarantee byte-for-byte `MessageEnvelope` v1.0 compatibility (exact camelCase keys, UTF-8 without BOM via `_SC_UTF8` table-variable conversion safe on non-UTF8 database collations, `JSON_OBJECT`/`JSON_ARRAY`/`JSON_QUERY`/`JSON_MODIFY`, strict `THROW 51001`–`51011` validation).
  - Ship zero-DDL production parity: idempotent `AutoCreate` (`CREATE OR ALTER PROCEDURE` preserving existing grants), read-only `ValidateOnly` checks for `[sb].[TSqlDialogPool]`, `[sb].[q_tsql_initiator]`, service, and stored procedures, `NEW_BROKER` purge of `[sb].[TSqlDialogPool]`, and `TopologyScriptGenerator` `GO`-delimited script + `GenerateSqlProducerGrantScript` (`GRANT EXECUTE` only to `sb_sql_producer`).
- **T-SQL Initiator Cleaner, Deadlock-Free Rotation & Diagnostics (`Service/Persistence`, `Broker`, `Management`, `Abstractions`):**
  - Add `ITSqlDialogPoolStore` / `SqlTSqlDialogPoolStore` and `TSqlInitiatorCleanerWorker` (`BackgroundService`) draining `EndDialog`/`Error` on `[sb].[q_tsql_initiator]` and asynchronously rotating expired `[sb].[TSqlDialogPool]` slots via two-transaction handoff (zero `WITH CLEANUP`, zero AB-BA deadlocks).
  - Retire `[sb].[TSqlDialogPool]` dialogs targeting torn-down temporary endpoints via `DialogPoolManager.RetireTargetServiceAsync`.
  - Add `ServiceBrokerHeaders.Source` (`"sb-source"`), `ServiceBrokerHeaders.Sources.TSql` (`"tsql"`), `ServiceBrokerHeaders.RoutingKey` (`"sb-routing-key"`), 3 bounded `servicebroker.tsql.*` metrics, `PipelineOverviewDto.TSqlInitiatorQueueDepth`, `IsDiscoveredUserEndpointQueue` exclusion for `q_tsql_initiator`, and optional `?sqlProducerRole=` on `GET /api/v1/topology/script`.
- **Comprehensive Unit + Real SQL Server Integration Verification & Dedicated Docs Wave.**

### Out of Scope
- SQL Server 2019 fallback paths (no `FOR JSON` legacy emulation).
- `protos/servicebroker/v1/broker.proto` or `ServiceBroker.Net.Client` / `ServiceBroker.Net.Testing` / `ServiceBroker.Net.EntityFrameworkCore` / `ServiceBroker.Net.Sagas` runtime changes.
- Request/Response (`sp_Request`) or recurring schedule creation from T-SQL.
- Changes to `WebUi/monitoring.html` (by default under `Q4`; `GET /api/v1/diagnostics/overview` and `GET /api/v1/topology/script?sqlProducerRole=...` expose full SRE/DBA APIs without UI bloat or CSP surface churn).

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (SQL Server 2019 Dropped & Platform Validation):** `EngineEditionValidator.Validate` rejects SQL Server 2019 (`ProductMajorVersion = 15`) on editions `2, 3, 4` with `ServiceBrokerUnsupportedEngineException`, accepts SQL Server 2022 (`16`) and 2025 (`17`) with `compatibility_level >= 160`, accepts Azure SQL Managed Instance (`EngineEdition = 8`, `ProductMajorVersion = 12`) when `compatibility_level >= 160`, and rejects `compatibility_level < 160` across all supported editions (`2, 3, 4, 8`).
2. **AC-2 (Schema v5 & Zero-DDL Production Parity):** `TopologyModel.CurrentSchemaVersion == 5` (`LibraryVersion = "2.4.0"`, 8 metadata tables, 4 system queues/services, 2 stored procedures); `AutoCreate` upgrades Schema v4 -> v5 idempotently (`CREATE OR ALTER PROCEDURE` preserving grants); `ValidateOnly` verifies `[sb].[TSqlDialogPool]`, `[sb].[q_tsql_initiator]`, `//servicebroker.net/services/system/tsql-initiator`, `[sb].[sp_Send]`, and `[sb].[sp_Publish]` read-only without executing DDL; and `TopologyScriptGenerator` emits valid `GO`-separated idempotent T-SQL + `sb_service_runtime` grants (zero DDL) + `sb_sql_producer` grants (`EXECUTE` only).
3. **AC-3 (Canonical `MessageEnvelope` v1.0 Round-Trip — `sp_Send`):** Calling `EXEC [sb].[sp_Send]` delivers a valid `MessageEnvelope` v1.0 deserialized cleanly by `SystemTextJsonMessageSerializer` and consumed by a real `.NET 10` gRPC `IConsumer<T>`, preserving `MessageId` (returned via `OUTPUT`), `CorrelationId` (defaulted to `MessageId`), `CausationId`, `ConversationId`, `SentAt`, `ExpiresAt` (from `@TimeToLiveSeconds`), `SourceService`, `DestinationService`, `SchemaVersion`, `sb-source = "tsql"`, `sb-message-kind = "command"`, `sb-partition-key`, `sb-routing-key`, custom headers, and typed payload.
4. **AC-4 (Multicast Fan-Out — `sp_Publish`):** Calling `EXEC [sb].[sp_Publish]` fans out atomically to all active subscribers in `[sb].[Subscriptions]` matching `@MessageType` in canonical ascending order, returns exact `@MatchedSubscribers OUTPUT`, sets `sb-message-kind = "event"` and omits `destinationService`, and completes cleanly with `@MatchedSubscribers = 0` when unsubscribed.
5. **AC-5 (Caller Transaction Atomicity & Trigger Safety):** Executing `INSERT` + `EXEC [sb].[sp_Publish]` inside a caller `BEGIN TRAN` delivers atomically on `COMMIT` and delivers `0` messages with `0` leaked dialogs on `ROLLBACK`. Executing `EXEC [sb].[sp_Publish]` inside an `AFTER INSERT` table trigger succeeds cleanly under trigger `XACT_ABORT` semantics.
6. **AC-6 (UTF-8 Multi-Byte Unicode Safety):** Payloads and headers containing CJK (`"日本語"`), currency (`"€99.95"`), emojis (`"🚀"`), quotes, and backslashes round-trip byte-for-byte into `.NET 10` consumers with zero `?` corruption on a default `SQL_Latin1_General_CP1_CI_AS` database.
7. **AC-7 (`PartitionKey` FIFO & `TimeToLiveSeconds`):** Sequential `sp_Send` calls with the same `@PartitionKey` map deterministically to the same `[sb].[TSqlDialogPool]` slot and deliver in strict FIFO order under multi-worker consumption; messages exceeding `@TimeToLiveSeconds` trigger `ExpiredMessagePolicy.MoveToDeadLetter` (`DeadLetterReason.MessageExpired`).
8. **AC-8 (Strict Input Validation `THROW 51001`–`51011`):** Invalid/unknown `@TargetEndpoint` (including attempts to target `system/*` or `*/dlq`), non-URN/uppercase/CLR `@MessageType`, malformed/scalar `@PayloadJson`, non-object or non-string `@HeadersJson`, reserved `sb-*` header spoofing, `> 64` total headers, `<= 0` `@TimeToLiveSeconds`, blank `@SourceEndpoint`, and UTF-8 envelopes exceeding `MaxMessageSizeBytes` all raise explicit `THROW 51001`–`51011` errors before any `SEND`.
9. **AC-9 (Least-Privilege `sb_sql_producer` Isolation):** A SQL user whose sole role membership is `sb_sql_producer` (granted ONLY `EXECUTE` on `[sb].[sp_Send]` and `[sb].[sp_Publish]`, confirmed lacking `RECEIVE`, DDL, and direct `SELECT` on `[sb].[Subscriptions]`/`[sb].[TSqlDialogPool]`) executes both `sp_Send` and `sp_Publish` successfully.
10. **AC-10 (Zero Dialog Leaks & Safe Rotation):** `TSqlInitiatorCleanerWorker` drains `EndDialog`/`Error` on `[sb].[q_tsql_initiator]` and rotates expired `[sb].[TSqlDialogPool]` dialogs via two-transaction standard `END CONVERSATION` (zero `WITH CLEANUP`). 1,000 sequential `sp_Send` calls + rotation leave `<= 16` pooled rows per target and `0` leaked `CLOSED`/`ERROR` rows in `sys.conversation_endpoints`.
11. **AC-11 (`NEW_BROKER` & Temporary Endpoint Teardown):** `NEW_BROKER` detection purges `[sb].[TSqlDialogPool]` cleanly alongside `[sb].[DialogPool]`; temporary endpoint teardown retires matching `[sb].[TSqlDialogPool]` handles cleanly before `DROP SERVICE`.
12. **AC-12 (Observability & Diagnostics):** `EndpointReceiveWorker` records `servicebroker.tsql.messages.received` for `sb-source = "tsql"` deliveries; `TSqlInitiatorCleanerWorker` records `servicebroker.tsql.dialogs.rotated` and `servicebroker.tsql.dialogs.cleaned`; `PipelineDiagnosticsService` excludes `q_tsql_initiator` from discovered user endpoints and populates `PipelineOverviewDto.TSqlInitiatorQueueDepth`; `GET /api/v1/topology/script?sqlProducerRole=sb_sql_producer` appends `sb_sql_producer` grants.
13. **AC-13 (Architecture Guards & Zero `WITH CLEANUP`):** `ArchitectureGuardTests` passes all namespace DAG rules, `RCS1060` (1 top-level type/file), `IDE0130`/`IDE0161`, and confirms `SqlTSqlDialogPoolStore.cs` and `TSqlInitiatorCleanerWorker.cs` contain zero `WITH CLEANUP`.
14. **AC-14 (SQL Server 2019 Test & Doc Removal):** `CoreMessagingLifecycleSucceedsOnSqlServer2019CompatibilityMatrix` is removed and replaced with `StartupFailsFastWhenDatabaseCompatibilityLevelIsBelow160`; all active SQL Server 2019 references in `README.md`, `docs/*`, `deploy/helm/servicebroker/README.md`, and `src/*/README.md` are updated to SQL Server 2022+ / Azure SQL MI.
15. **AC-15 (Full Release Gate & 7-Package `.nupkg` Audit):** `dotnet format --verify-no-changes`, Release build (`0` warnings), all 7 `.nupkg` builds with `EnablePackageValidation`, Unit tests, and SQL Server Integration tests pass with zero third-party trademarks and pure LF line endings.
16. **AC-16 (Parallel Dual Review & Status Closure):** Parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major); `docs/fullfeature/22/README.md`, `docs/fullfeature/22-tsql-native-enqueue-procedures.md`, and `docs/fullfeature/README.md` are updated to Done.

---

## 3. Architectural Decisions (`D1` – `D9`)

### D1. Platform Floor: `ProductMajorVersion >= 16` (On-Prem/IaaS) + Azure SQL MI + `COMPATIBILITY_LEVEL >= 160`
- **Decision:** Probe `SERVERPROPERTY('EngineEdition')`, `SERVERPROPERTY('ProductMajorVersion')`, and `sys.databases.compatibility_level` in `TopologyProvisioner.ProbeReadinessSql` and enforce inside `EngineEditionValidator.Validate(...)`:
  - `EngineEdition` must be in `{2, 3, 4, 8}`.
  - If `EngineEdition != 8` (Standard `2`, Enterprise/Developer `3`, Express/LocalDB `4`), require `ProductMajorVersion >= 16` (SQL Server 2022+).
  - **Azure SQL Managed Instance (`EngineEdition = 8`):** exempt from `ProductMajorVersion >= 16` because Microsoft's cloud engine reports `SERVERPROPERTY('ProductMajorVersion') = 12` (V12) while running the latest engine bits.
  - Across **all** supported editions (`2, 3, 4, 8`), require `compatibility_level >= 160` (required by SQL Server 2022 for `JSON_OBJECT`, `JSON_ARRAY`, and `ISJSON(..., OBJECT)`). Failure throws `ServiceBrokerUnsupportedEngineException` with actionable remediation (`ALTER DATABASE [<db>] SET COMPATIBILITY_LEVEL = 160;`).
- **Rationale:** Prevents silent runtime crashes when migrated databases on SQL Server 2022 or Azure SQL MI remain at `COMPATIBILITY_LEVEL = 150`, while avoiding a false-positive rejection on Azure SQL Managed Instance (`ProductMajorVersion = 12`).

### D2. Dedicated System Initiator Service Aligned with Existing `TopologyModel` URI Convention
- **Decision:** Provision queue `[sb].[q_tsql_initiator]` (`TopologyModel.DefaultTSqlInitiatorQueueName`) and service URI `{servicePrefix}/services/system/tsql-initiator` (default `//servicebroker.net/services/system/tsql-initiator`), bound to the existing messaging contract `//servicebroker.net/v1/contracts/messaging`.
- **Rationale:** Matches existing system services (`//servicebroker.net/services/system/retry` and `//servicebroker.net/services/system/scheduler`) instead of introducing a one-off `/v1/services/...` path; reuses the immutable v1 messaging contract; keeps `PipelineDiagnosticsService` (`IsDiscoveredUserEndpointQueue`) and `SqlDialogMaintenanceStore` clean.

### D3. Zero-Write-Contention `[sb].[TSqlDialogPool]` + Async Broker-Side Rotation (Trigger & `XACT_ABORT ON` Safe)
- **Decision:** Store T-SQL pooled dialogs in a dedicated table `[sb].[TSqlDialogPool]` keyed by `PRIMARY KEY CLUSTERED ([TargetService], [SlotIndex])` with columns `([TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc])` — **intentionally omitting a per-message `[MessageCount]` column**.
  - **Hot path (`sp_Send` / `sp_Publish`):** Plain `SELECT @handle = [ConversationHandle] FROM [sb].[TSqlDialogPool] WHERE [TargetService] = @targetServiceUri AND [SlotIndex] = @slotIndex;` — **zero table writes, zero `UPDLOCK`, zero `END CONVERSATION`, zero peer blocking** across concurrent ERP transactions.
  - **Cold-start path (only when row is missing):** `SELECT ... WITH (UPDLOCK, HOLDLOCK)` on `(TargetService, SlotIndex)` -> re-check -> `BEGIN DIALOG CONVERSATION` -> `INSERT`. If the caller rolls back on a cold slot, SQL Server rolls back `BEGIN DIALOG`, `INSERT`, and `SEND` atomically. If the caller rolls back on a warm slot, only `SEND` rolls back while the pooled dialog stays healthy.
  - **Dialog rotation (every `MaxDialogAge`, default 1 hour):** Performed **asynchronously by `TSqlInitiatorCleanerWorker`** outside any caller transaction using a **deadlock-free two-transaction handoff** (Tx 1 opens `@newHandle` and atomically swaps `[TSqlDialogPool]` where `ConversationHandle = @oldHandle`; Tx 2 closes `@oldHandle` via standard `END CONVERSATION @oldHandle;` — zero `WITH CLEANUP`, zero AB-BA deadlocks, and zero `XACT_ABORT` risk inside triggers).
  - **Why not per-call dialogs?** Per-call dialogs break strict SQL Service Broker FIFO ordering for `@PartitionKey` across parallel `EndpointReceiveWorker`s (because `RELATED_CONVERSATION_GROUP` is local to the initiator and is not transmitted to the target queue) and require target-side close choreography across ACK/NACK/DLQ/DelayedRedelivery paths.
- **Slot Hashing:** Default 16 slots per target service (`TopologyModel.DefaultTSqlDialogPoolSize = 16`):
  - With `@PartitionKey`: `CAST(SUBSTRING(HASHBYTES('SHA2_256', @PartitionKey), 1, 4) AS BIGINT) % 16` (unsigned 4-byte `BIGINT` modulo — never overflows `INT_MIN`, guarantees deterministic `0..15` FIFO affinity).
  - Without `@PartitionKey`: `CAST(CAST(NEWID() AS VARBINARY(4)) AS BIGINT) % 16` (uniform `0..15` distribution with zero overflow).

### D4. Least-Privilege `sb_sql_producer` Security via `WITH EXECUTE AS OWNER` (Zero Dynamic SQL, `TRUSTWORTHY = OFF`)
- **Decision:** Declare `[sb].[sp_Send]` and `[sb].[sp_Publish]` with **`WITH EXECUTE AS OWNER`** and **strictly zero dynamic SQL** (`EXEC`/`sp_executesql`). Grant `sb_sql_producer` **exclusively**:
  ```sql
  GRANT EXECUTE ON [sb].[sp_Send] TO [sb_sql_producer];
  GRANT EXECUTE ON [sb].[sp_Publish] TO [sb_sql_producer];
  ```
- **Rationale:** SQL Server ownership chaining does **not** bypass `SEND ON SERVICE` or `sys.services` `VIEW DEFINITION` checks. `WITH EXECUTE AS OWNER` executes inside the current database sandbox (works with `TRUSTWORTHY = OFF`), requires **zero** `RECEIVE`, **zero** DDL, **zero** direct table grants (`[sb].[Subscriptions]`, `[sb].[TSqlDialogPool]`), and **zero** per-endpoint `GRANT SEND ON SERVICE` maintenance as new endpoints are added. Strict allowlist validation on `@TargetEndpoint` (`^[a-z0-9][a-z0-9_-]{0,63}$` verified in `sys.services` under `{servicePrefix}/services/{endpoint}`) guarantees `sb_sql_producer` cannot target system queues, DLQs, or arbitrary objects.
- **Upgrade Safety:** Both procedures use `CREATE OR ALTER PROCEDURE`, preserving all existing `GRANT EXECUTE` permissions across upgrades.

### D5. Canonical `MessageEnvelope` v1.0 Byte-for-Byte Fidelity (Correction Over Roadmap Draft)
- **Decision:** Match the real `ServiceBroker.Net.Protocol.MessageEnvelope` + `SystemTextJsonMessageSerializer` camelCase schema verbatim (correcting draft field names `version`/`sourceEndpoint`/`destinationEndpoint`/top-level `partitionKey` from `22-tsql-native-enqueue-procedures.md`):
  - `envelopeVersion` (`"1.0"`), `messageId` (lowercase `D`), `messageType`, `messageTypes` (`JSON_ARRAY(@MessageType)`), `schemaVersion` (parsed from trailing `:vN`, default `1`), `correlationId` (`COALESCE(@CorrelationId, @MessageId)`), optional `causationId`, optional `conversationId`, `sentAt` (ISO-8601 UTC `...Z`), optional `expiresAt`, `sourceService` (`@SourceEndpoint`, default `"tsql"`), optional `destinationService` (target service URI on `sp_Send`, omitted on `sp_Publish`), `contentType` (`"application/json; charset=utf-8"`), `headers` (`JSON_QUERY(@mergedHeadersJson)`), `payload` (`JSON_QUERY(@PayloadJson)`), using `JSON_OBJECT(... ABSENT ON NULL)`.
  - Headers are validated via `OPENJSON(@HeadersJson)` (every entry must be JSON string `[type] = 1`, key `1..256`, value `<= 4096`, no `sb-` prefix, total headers `<= 64`) and merged using `JSON_MODIFY(..., N'$."sb-..."', ...)` (zero string concatenation; automatically escapes special characters).
  - System headers injected: `sb-source = "tsql"`, `sb-message-kind = "command"` (`sp_Send`) / `"event"` (`sp_Publish`), optional `sb-partition-key = @PartitionKey`, optional `sb-routing-key = @RoutingKey`.

### D6. Database-Collation-Independent UTF-8 Encoding (`_SC_UTF8` Table Variable)
- **Decision:** Convert `@envelopeJson NVARCHAR(MAX)` to UTF-8 `VARBINARY(MAX)` using a local table variable with an explicit UTF-8 supplementary-character collation:
  ```sql
  DECLARE @utf8Buffer TABLE (
      [Utf8Text] VARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC_UTF8 NOT NULL
  );
  INSERT INTO @utf8Buffer ([Utf8Text]) VALUES (@envelopeJson);
  DECLARE @body VARBINARY(MAX);
  SELECT @body = CAST([Utf8Text] AS VARBINARY(MAX)) FROM @utf8Buffer;
  ```
- **Rationale:** On default non-UTF8 SQL Server databases (`SQL_Latin1_General_CP1_CI_AS`), `CAST(@envelopeJson AS VARCHAR(MAX)) COLLATE Latin1_General_100_UTF8` converts to legacy CP1252 *first*, permanently turning CJK, Euro signs, and emojis into `?`. Inserting `NVARCHAR(MAX)` directly into a `VARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC_UTF8` table-variable column performs direct UTF-16 -> UTF-8 encoding without BOM regardless of database collation, and `DATALENGTH(@body)` yields the exact UTF-8 byte count for `@maxMessageSizeBytes` enforcement.

### D7. `sp_Publish` Deadlock-Free Subscriber Ordering & Zero-Subscriber Semantics
- **Decision:** `sp_Publish` queries `SELECT DISTINCT [SubscriberService] FROM [{schema}].[Subscriptions] WHERE [MessageType] = @MessageType ORDER BY [SubscriberService] ASC;` into a table variable and loops in canonical ascending order, calling `SEND ON CONVERSATION` inside the caller's ambient transaction. Zero matched subscribers sets `@MatchedSubscribers = 0` and succeeds cleanly (matching `MulticastPublishEndpoint` `FR-025`).

### D8. `GO` Batch Separation for Stored Procedures in `TopologyScriptGenerator`
- **Decision:** Emit `GO` immediately before and after every `CREATE OR ALTER PROCEDURE` statement in `TopologyScriptGenerator.GenerateProvisioningScript(...)` so generated scripts execute cleanly in `sqlcmd`, SSMS, and migration runners (SQL Server requires `CREATE OR ALTER PROCEDURE` to be the first statement in its batch).

### D9. Observability & Management Surface (Additive, Zero WebUI Bloat)
- **Decision:**
  - Add `ServiceBrokerHeaders.Source` (`"sb-source"`), `ServiceBrokerHeaders.Sources.TSql` (`"tsql"`), and `ServiceBrokerHeaders.RoutingKey` (`"sb-routing-key"`).
  - Add 3 bounded OpenTelemetry metrics (`servicebroker.tsql.messages.received`, `servicebroker.tsql.dialogs.rotated`, `servicebroker.tsql.dialogs.cleaned`) -> total `servicebroker.*` metrics rises from `52` to `55`.
  - Add trailing defaulted `long TSqlInitiatorQueueDepth = 0` to `PipelineOverviewDto` and exclude `q_tsql_initiator` from `PipelineDiagnosticsService.IsDiscoveredUserEndpointQueue`.
  - Add optional `?sqlProducerRole=` query parameter to `GET /api/v1/topology/script` (plus trailing defaulted `string? SqlProducerRole = null` on `TopologyScriptResponse`).

---

## 4. Schema v5 DDL, Stored Procedure Contracts, Error Catalog & SQL Server 2019 Removal Inventory

### 4.1 New SQL Objects (Schema v5, `LibraryVersion = "2.4.0"`)
1. **Queue:** `[sb].[q_tsql_initiator]` (`STATUS = ON, RETENTION = OFF, POISON_MESSAGE_HANDLING (STATUS = ON)`)
2. **Service:** `[//servicebroker.net/services/system/tsql-initiator]` ON QUEUE `[sb].[q_tsql_initiator]` (`[//servicebroker.net/v1/contracts/messaging]`)
3. **Metadata Table (`[sb].[TSqlDialogPool]`):**
   ```sql
   IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'sb' AND t.name = N'TSqlDialogPool')
   CREATE TABLE [sb].[TSqlDialogPool] (
       [TargetService]      NVARCHAR(256)    NOT NULL,
       [SlotIndex]          INT              NOT NULL,
       [ConversationHandle] UNIQUEIDENTIFIER NOT NULL,
       [CreatedAtUtc]       DATETIME2(3)     NOT NULL,
       [ExpiresAtUtc]       DATETIME2(3)     NOT NULL,
       CONSTRAINT [PK_sb_TSqlDialogPool] PRIMARY KEY CLUSTERED ([TargetService], [SlotIndex])
   );
   ```
4. **Stored Procedures (`CREATE OR ALTER PROCEDURE` in separate `GO`-delimited batches):**
   - **`[sb].[sp_Send]`** (`WITH EXECUTE AS OWNER`):
     - `@TargetEndpoint NVARCHAR(128)`
     - `@MessageType NVARCHAR(256)`
     - `@PayloadJson NVARCHAR(MAX)`
     - `@MessageId UNIQUEIDENTIFIER = NULL OUTPUT`
     - `@CorrelationId UNIQUEIDENTIFIER = NULL`
     - `@PartitionKey NVARCHAR(256) = NULL`
     - `@HeadersJson NVARCHAR(MAX) = NULL`
     - `@TimeToLiveSeconds INT = NULL`
     - `@SourceEndpoint NVARCHAR(128) = N'tsql'`
     - `@RoutingKey NVARCHAR(256) = NULL`
     - `@CausationId UNIQUEIDENTIFIER = NULL` *(optional, see `Q3`)*
     - `@ConversationId UNIQUEIDENTIFIER = NULL` *(optional, see `Q3`)*
   - **`[sb].[sp_Publish]`** (`WITH EXECUTE AS OWNER`):
     - `@MessageType NVARCHAR(256)`
     - `@PayloadJson NVARCHAR(MAX)`
     - `@MessageId UNIQUEIDENTIFIER = NULL OUTPUT`
     - `@CorrelationId UNIQUEIDENTIFIER = NULL`
     - `@PartitionKey NVARCHAR(256) = NULL`
     - `@HeadersJson NVARCHAR(MAX) = NULL`
     - `@TimeToLiveSeconds INT = NULL`
     - `@SourceEndpoint NVARCHAR(128) = N'tsql'`
     - `@RoutingKey NVARCHAR(256) = NULL`
     - `@MatchedSubscribers INT = NULL OUTPUT`
     - `@CausationId UNIQUEIDENTIFIER = NULL` *(optional, see `Q3`)*
     - `@ConversationId UNIQUEIDENTIFIER = NULL` *(optional, see `Q3`)*

### 4.2 Explicit Validation Error Catalog (`THROW 51001`–`51011`, State `1`)

| Error # | Trigger Condition |
| :---: | :--- |
| `51001` | `@TargetEndpoint` is null/empty, `> 64` chars, or violates `^[a-z0-9][a-z0-9_-]{0,63}$` (`Latin1_General_100_BIN2`). |
| `51002` | Resolved target service URI `{servicePrefix}/services/{@TargetEndpoint}` does not exist in `sys.services`. |
| `51003` | `@MessageType` is null/empty, `> 256` chars, does not start with `urn:`, violates lowercase URN allowlist, or contains CLR markers (`', version='`, `` '`' ``). |
| `51004` | `@PayloadJson` is null/empty or `ISJSON(@PayloadJson) <> 1` (malformed JSON or bare scalar). |
| `51005` | `@HeadersJson` (when provided) fails `ISJSON(@HeadersJson, OBJECT) = 1`. |
| `51006` | Any entry in `OPENJSON(@HeadersJson)` has `[type] <> 1` (non-string value), blank key, key `> 256` chars, or value `> 4096` chars. |
| `51007` | Any key in `@HeadersJson` starts with reserved prefix `sb-` (case-insensitive). |
| `51008` | Total headers (caller headers + injected system headers) exceed `64`. |
| `51009` | `@TimeToLiveSeconds IS NOT NULL AND @TimeToLiveSeconds <= 0`. |
| `51010` | `@SourceEndpoint` is null or whitespace. |
| `51011` | UTF-8 encoded `@body` (`DATALENGTH(@body)`) exceeds configured `MaxMessageSizeBytes` (default `4,194,304` bytes). |

### 4.3 SQL Server 2019 Removal Inventory

| Category | File | Action |
| :--- | :--- | :--- |
| **Runtime Validator** | `src/ServiceBroker.Net.Service/Topology/EngineEditionValidator.cs` | Enforce `ProductMajorVersion >= 16` (exempt `EngineEdition = 8`) + `compatibility_level >= 160`; remove `2019` from exception message. |
| **Unit Tests** | `src/ServiceBroker.Net.Tests/Unit/EngineEditionValidatorTests.cs` | Add `ProductMajorVersion = 15` rejection, Azure SQL MI `12` acceptance, and `compatibility_level < 160` rejection tests. |
| **Integration Tests** | `src/ServiceBroker.Net.Tests/Integration/Phase12ProductionReadinessIntegrationTests.cs` | Remove `CoreMessagingLifecycleSucceedsOnSqlServer2019CompatibilityMatrix` (`mcr.microsoft.com/mssql/server:2019-latest`); replace with `StartupFailsFastWhenDatabaseCompatibilityLevelIsBelow160`. |
| **Root README** | `README.md` | Update SQL Server badge, Mermaid diagram, and "When to Choose" to `2022 | 2025 | Azure SQL MI` (`COMPATIBILITY_LEVEL >= 160`). |
| **Helm README** | `deploy/helm/servicebroker/README.md` | Update Prerequisites to `SQL Server 2022 / 2025 / Azure SQL Managed Instance` (`COMPATIBILITY_LEVEL >= 160`). |
| **Package README** | `src/ServiceBroker.Net.Client/README.md` | Update Prerequisites to `SQL Server 2022 / 2025 or Azure SQL Managed Instance`. |
| **Active Docs** | `docs/operations-runbook.md` | Remove SQL Server 2019 row from Supported Platforms; add `COMPATIBILITY_LEVEL >= 160` and Azure SQL MI notes. |
| **Active Docs** | `docs/configuration-and-security-reference.md` | Update prerequisites to `SQL Server 2022+ / Azure SQL MI` (`COMPATIBILITY_LEVEL >= 160`). |
| **Active Docs** | `docs/developer-guide.md` | Update integration test comment (`# Real SQL Server 2022 Integration tests (Testcontainers.MsSql)`). |
| **Active Docs** | `docs/migration-from-amqp-brokers.md` | Update checklist to `2022, 2025, or Azure SQL Managed Instance` (`COMPATIBILITY_LEVEL >= 160`). |

*(Historical ADRs under `docs/spec/` and completed feature plans under `docs/fullfeature/3`–`19` are preserved as historical records and are not rewritten.)*

---

## 5. Execution Rules, 4-Wave Plan & Risk Matrix

1. **Sequential Execution (`Workspace: "inherit"`):** Waves 1–4 execute sequentially via `dotnet-implementer` in `Workspace: "inherit"` so every deterministic gate passes cleanly before the next wave starts.
2. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage, commit, or `.gitignore` any local agent/skill files (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`).

| Wave | Plan Document | Executor | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-sql2022-floor-and-schema-v5-ddl.md`](./wave-1-sql2022-floor-and-schema-v5-ddl.md) | `dotnet-implementer` | `Abstractions` headers/metrics/DTOs, SQL 2019 removal (`EngineEditionValidator` + `TopologyProvisioner`), Schema v5 `TopologyModel` + `TopologyScriptGenerator` (`[sb].[TSqlDialogPool]`, `[sb].[q_tsql_initiator]`, `[sb].[sp_Send]`, `[sb].[sp_Publish]`, `sb_sql_producer` grants), Unit tests. | Format + Release Build + Unit Tests |
| **Wave 2** | [`wave-2-initiator-cleaner-rotation-and-diagnostics.md`](./wave-2-initiator-cleaner-rotation-and-diagnostics.md) | `dotnet-implementer` | `ITSqlDialogPoolStore` / `SqlTSqlDialogPoolStore`, `TSqlInitiatorCleanerWorker` (drain + two-tx rotation), `DialogPoolManager` T-SQL retirement, `EndpointReceiveWorker` metric, `PipelineDiagnosticsService`, `TopologyManagementService` + `ManagementApiEndpoints`, `ArchitectureGuardTests`, Unit tests. | Format + Release Build + Unit Tests |
| **Wave 3** | [`wave-3-sql-integration-atomicity-and-security-tests.md`](./wave-3-sql-integration-atomicity-and-security-tests.md) | `dotnet-implementer` | Replace SQL 2019 test with `compat < 160` fail-fast test; full `TSqlNativeBridgeIntegrationTests` (round-trip `sp_Send`/`sp_Publish`, `COMMIT`/`ROLLBACK`/trigger atomicity, UTF-8 Unicode, `PartitionKey` FIFO, TTL, `51001`–`51011`, `sb_sql_producer`, v4->v5 upgrade, `ValidateOnly`, `NEW_BROKER`, 1,000-call zero-leak + rotation). | Format + Release Build + Unit + SQL Integration Tests |
| **Wave 4** | [`wave-4-docs-readmes-release-gate-and-dual-review.md`](./wave-4-docs-readmes-release-gate-and-dual-review.md) | `dotnet-implementer` + Dual Reviewers (read-only) | Drop 2019 & document Feature #22 across `README.md`, `docs/*`, Helm README, and package READMEs; full Release gate + 7-package `.nupkg` audit; parallel read-only `dotnet-reviewer` + `dotnet-clean-reviewer` (`PASS`); status closure. | Full Release Gate + 7-Package Audit + Dual `PASS` |

### Risk Matrix

| Risk | Mitigation |
| :--- | :--- |
| Azure SQL MI (`EngineEdition = 8`) reports `ProductMajorVersion = 12` | Exempt `EngineEdition = 8` from `ProductMajorVersion >= 16` check; enforce `compatibility_level >= 160` on all supported editions (`D1`). |
| Multi-byte UTF-8 Unicode corrupted to `?` on default `SQL_Latin1_General_CP1_CI_AS` DB | Encode via local table variable column `VARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC_UTF8` (`D6`); verified in SQL integration test. |
| Concurrent ERP transactions blocking or deadlocking on dialog pool writes | Hot path in `sp_Send`/`sp_Publish` is read-only (`SELECT` only, zero `MessageCount` updates); rotation is async in `TSqlInitiatorCleanerWorker` (`D3`); `sp_Publish` orders subscribers ascending (`D7`). |
| Trigger / `XACT_ABORT ON` doomed transactions from stale handles or `END CONVERSATION` | Never call `END CONVERSATION` inside `sp_Send`/`sp_Publish`; `NEW_BROKER` purges `[sb].[TSqlDialogPool]`; rotation swaps handles before closing old handle in Tx 2 (`D3`). |
| `CREATE OR ALTER PROCEDURE` syntax error in batched scripts | Emit `GO` before and after every stored procedure statement in `TopologyScriptGenerator.GenerateProvisioningScript` (`D8`). |
| `q_tsql_initiator` surfacing as a phantom user endpoint in WebUI / diagnostics | Exclude `model.TSqlInitiatorQueueName` inside `PipelineDiagnosticsService.IsDiscoveredUserEndpointQueue` (`D9`). |
| `sb_sql_producer` privilege escalation or system-queue abuse | `WITH EXECUTE AS OWNER` + zero dynamic SQL + `TRUSTWORTHY = OFF` + strict `^[a-z0-9][a-z0-9_-]{0,63}$` validation + `sys.services` check scoped to `{servicePrefix}/services/{endpoint}` (`D4`). |

---

## 6. Open Decisions for Sign-Off (`Q1` – `Q4`)

1. **Q1 (`COMPATIBILITY_LEVEL >= 160` Strict Enforcement):** Approve failing fast at startup with `ServiceBrokerUnsupportedEngineException` whenever `sys.databases.compatibility_level < 160` (on both SQL Server 2022+ and Azure SQL MI), with remediation message `ALTER DATABASE [<db>] SET COMPATIBILITY_LEVEL = 160;`? *(Recommended: **Yes** — guarantees `JSON_OBJECT` and `ISJSON(..., OBJECT)` never fail at runtime.)*
2. **Q2 (`sb_sql_producer` Execution Context):** Approve `WITH EXECUTE AS OWNER` + zero dynamic SQL + `TRUSTWORTHY = OFF` so `sb_sql_producer` receives strictly `GRANT EXECUTE ON [sb].[sp_Send]` and `GRANT EXECUTE ON [sb].[sp_Publish]` (zero `RECEIVE`, zero DDL, zero direct table/service grants)? *(Alternative: caller-context execution requiring explicit `GRANT SEND ON SERVICE::...` per endpoint + `SELECT` on `[sb].[Subscriptions]` + DML on `[sb].[TSqlDialogPool]`. Recommended: **`WITH EXECUTE AS OWNER`**.)*
3. **Q3 (Stored Procedure Extra Optional Parameters):** Approve adding optional trailing `@CausationId UNIQUEIDENTIFIER = NULL` and `@ConversationId UNIQUEIDENTIFIER = NULL` to `[sb].[sp_Send]` and `[sb].[sp_Publish]` alongside the parameters in `22-tsql-native-enqueue-procedures.md` for full `MessageEnvelope` v1.0 fidelity? *(Recommended: **Yes** — purely optional trailing defaults.)*
4. **Q4 (`monitoring.html` Topology Export Input):** Keep `WebUi/monitoring.html` unchanged (expose `sqlProducerRole` via REST API `GET /api/v1/topology/script?sqlProducerRole=sb_sql_producer` and `TSqlInitiatorQueueDepth` via `/api/v1/diagnostics/overview`, zero UI/CSP churn), **OR** add an optional `T-SQL Producer Role` input box next to `grantRoleInput` on the Topology tab (which adds a Live Browser E2E verification step via headed Chrome DevTools MCP)? *(Recommended: **Keep `monitoring.html` unchanged**.)*
