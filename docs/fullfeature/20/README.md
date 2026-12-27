# Feature 20 Specification & Execution Plan: Recurring CRON Scheduling & WebUI Management

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/20-recurring-cron-scheduling.md`](../20-recurring-cron-scheduling.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Breaking-Change Risk:** **Low / Additive** — purely additive public contracts (`IRecurringMessageScheduler`, `CronExpression`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleOrigin`, `RecurringScheduleHandle`, management DTOs including manual create/update requests), additive trailing defaulted parameters on `ManagementCapabilitiesDto` and `PipelineOverviewDto`, additive Protobuf RPCs (`broker.proto`), additive Schema v4 table `[sb].[RecurringSchedules]` (including `[Origin]`) + indexes + least-privilege DML grants, additive gRPC ACL `AllowManageRecurringSchedules`, and additive WebUI `Recurring Schedules` panel with Create/Edit modal for manual schedules.
- **Legal / Trademark Safety:** Zero third-party broker or scheduler brand names anywhere in C# code, XML docs, UI text, `<PackageTags>`, or documentation.
- **Line Endings & Style:** UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, full XML docs on all `public` APIs.

---

## 1. Goal & Scope

Deliver **zero-polling, ACID, MIT-licensed recurring CRON scheduling** natively on top of SQL Server Service Broker's `BEGIN CONVERSATION TIMER` engine (`[sb].[q_scheduler]` + `ScheduledMessageWorker`), complete with DST-safe `TimeZoneInfo` evaluation, misfire policies, idempotent multi-replica `ScheduleKey` upserts, deny-by-default gRPC ACLs, RBAC Management REST API + Monitoring WebUI management (`Pause`, `Resume`, `Trigger Now`, `Delete`), and deterministic virtual-time `ITestHarness` parity.

### In Scope
- **Wave 1 — Public Contracts, Protobuf & Zero-Dependency DST-Safe CRON Evaluator:**
  - `ServiceBroker.Net.Abstractions`: `IRecurringMessageScheduler`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleOrigin` (`Grpc = 0`, `Manual = 1`), `RecurringScheduleHandle`, `RecurringScheduleKeyValidator`, zero-dependency pure C# 14 `CronExpression` (5-field, 6-field with leading seconds, standard `@` macros, DST spring-forward/fall-back safety), `ServiceBrokerHeaders` (`sb-recurring-schedule-key`, `sb-recurring-fire-time-utc`), `ServiceBrokerDiagnostics` + `ServiceBrokerMetrics` recurring telemetry, and Management DTOs (`RecurringScheduleDto`, `RecurringSchedulesResponse`, `RecurringScheduleActionResponse`, `TriggerRecurringScheduleResponse`, `DeleteRecurringScheduleResponse`, `CreateManualRecurringScheduleRequest`, `UpdateManualRecurringScheduleRequest`, plus trailing defaulted `CanManageRecurringSchedules` on `ManagementCapabilitiesDto` and `ActiveRecurringScheduleCount` on `PipelineOverviewDto`).
  - `protos/servicebroker/v1/broker.proto`: 5 additive unary RPCs (`UpsertRecurringSchedule`, `PauseRecurringSchedule`, `ResumeRecurringSchedule`, `TriggerRecurringSchedule`, `DeleteRecurringSchedule`) and messages.
- **Wave 2 — Schema v4 DDL, Store & Atomic Fire-and-Rearm Timer Engine (`Service`):**
  - Bump `TopologyModel.CurrentSchemaVersion` from `3` to `4` (`LibraryVersion = "2.3.0"`), add `[sb].[RecurringSchedules]` (with `[Origin] TINYINT NOT NULL DEFAULT (0)`) with filtered unique index (`WHERE [ConversationHandle] IS NOT NULL`) and listing index (`IsPaused, NextFireTimeUtc`, including `[Origin]`).
  - Ship zero-DDL production parity: idempotent `AutoCreate` DDL + `NEW_BROKER` handle reset in `TopologyProvisioner`, read-only table + index checks in `ValidateOnly`, and deterministic T-SQL + least-privilege `sb_service_runtime` DML grants in `TopologyScriptGenerator`.
  - Implement `SqlRecurringScheduleStore` (idempotent `UPDLOCK, HOLDLOCK` multi-replica upsert preserving `IsPaused`, PK-first claim/update), `RecurringEnvelopeBuilder` (fresh UUIDv7 `MessageId`, `SentAt`, `ExpiresAt` from `TimeToLiveMs`, recurring headers), `RecurringScheduleService` (strict `Grpc` vs `Manual` origin immutability, zero AB-BA deadlock two-transaction dialog cleanup), startup orphan timer reconciliation, and atomic fire-and-rearm in `ScheduledMessageWorker` (zero table polling, zero `WITH CLEANUP`).
- **Wave 3 — Client SDK, gRPC ACLs, Aspire Wildcard Policy & `ITestHarness`:**
  - `ServiceBroker.Net.Service`: `EndpointAclRule.AllowManageRecurringSchedules`, `BrokerAclOperation.ManageRecurringSchedule`, `EndpointAclEvaluator`, `BrokerSecurityOptionsValidator`, `BrokerAuthorizationInterceptor` (enforcing `AllowManageRecurringSchedules` + target `AllowScheduleSend`/`AllowSchedulePublish` on upsert), and `BrokerGrpcService` RPC handlers.
  - `ServiceBroker.Net.Aspire.Hosting`: add `AllowManageRecurringSchedules__0 = "*"` to `ApplyWildcardPolicy`.
  - `ServiceBroker.Net.Client`: `IBrokerGrpcTransport` / `GrpcBrokerTransport` / `GrpcProtoMapper` wiring, singleton `IRecurringMessageScheduler` registration, and `AddRecurringSend<TMessage>` / `AddRecurringPublish<TMessage>` startup declarations executed in `ServiceBrokerClientHostedService.StartAsync` (including 0-endpoint producer hosts).
  - `ServiceBroker.Net.Testing`: `InMemoryRecurringScheduler` (`TimeProvider.CreateTimer`-backed with full DST and misfire parity), `ITestHarness.RecurringScheduler`, and `ITestHarness.GetActiveRecurringScheduleCount()`.
- **Wave 4 — Management REST API, Monitoring WebUI Panel & Live Browser E2E:**
  - `GET /api/v1/recurring` (`Viewer`, payload/header redaction unless `EnablePayloadInspection && PayloadReader`), `POST /api/v1/recurring` (create `Manual` schedule), `PUT /api/v1/recurring/{key}` (edit `Manual` schedule only; `403` for `Grpc` origin; redaction-safe optional `Payload`/`Headers`), `POST /api/v1/recurring/{key}/pause`, `POST /api/v1/recurring/{key}/resume`, `POST /api/v1/recurring/{key}/trigger`, `DELETE /api/v1/recurring/{key}` (`Operator`, blocked in `ReadOnlyMode`, CSRF-protected, audited via `ManagementAuditEndpointFilter`). Operational controls (`inspect`, `pause`, `resume`, `trigger now`, `delete`) apply equally to both `Grpc` and `Manual` origins.
  - `monitoring.html`: `Recurring` KPI tile + `Recurring Schedules` tab/panel (`Origin` column with `gRPC`/`Manual` badge, `+ Create Manual Schedule` header button, `Edit` action strictly on `Manual` rows, Create/Edit Manual Schedule modal with redaction-safe edit hint, strict SHA-256 CSP, zero inline handlers, payload redaction, RBAC button gating, live `Pause`/`Resume`/`Trigger Now`/`Delete` for both origins).
  - Headed Chrome DevTools MCP live browser E2E verification (zero Playwright).
- **Wave 5 — Documentation, Package READMEs, Release Gate & Parallel Dual Review:**
  - Update root `README.md`, `docs/developer-guide.md`, `docs/configuration-and-security-reference.md`, `docs/operations-runbook.md`, and affected package READMEs (`Abstractions`, `Client`, `Testing`) with NuGet-safe absolute GitHub URLs.
  - Full `.NET 10` Release gate, 7-package `.nupkg` validation, trademark/link/LF audit, parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and roadmap status closure.

### Out of Scope
- Transactional Outbox / EF Core integration (`ServiceBroker.Net.Outbox.Abstractions`, `ServiceBroker.Net.EntityFrameworkCore`): recurring schedule definitions are idempotent control-plane declarations owned strictly by the broker, not per-transaction business outbox rows.
- Atomic consume-and-upsert inside `DeliveryAck` (one-shot `IMessageScheduler` already covers consumer-transactional delayed follow-ups).
- Calendar-based holiday exclusions or non-CRON RRULE recurrence syntax.
- Editing **gRPC-defined** (`Origin = Grpc`) recurring schedule definitions from the Management API or WebUI (gRPC definitions remain immutable from the WebUI and are owned strictly by versioned application code; only `Manual` schedules created in the WebUI/Management API are editable there, while `inspect`, `pause`, `resume`, `trigger now`, and `delete` apply to both origins).

---

## 2. Acceptance Criteria (`AC-1` – `AC-18`)

1. **AC-1 (Public Contracts & Zero External Dependencies):** `ServiceBroker.Net.Abstractions` exposes `IRecurringMessageScheduler`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleOrigin` (`Grpc = 0`, `Manual = 1`), `RecurringScheduleHandle`, `CronExpression`, `RecurringScheduleKeyValidator`, `ServiceBrokerHeaders.RecurringScheduleKey` (`"sb-recurring-schedule-key"`), `ServiceBrokerHeaders.RecurringFireTimeUtc` (`"sb-recurring-fire-time-utc"`), recurring telemetry in `ServiceBrokerDiagnostics`/`ServiceBrokerMetrics`, and Management DTOs (including `CreateManualRecurringScheduleRequest` and `UpdateManualRecurringScheduleRequest`) with **zero** new package references and passing `EnablePackageValidation`.
2. **AC-2 (CRON Parser & DST-Safe Evaluation):** `CronExpression` supports 5-field standard CRON, 6-field CRON with leading seconds, `*`, `,`, `-`, `/`, named months (`JAN`–`DEC`), named days-of-week (`SUN`–`SAT`, `0`/`7` = Sunday), POSIX DOM/DOW OR semantics, and `@yearly`/`@annually`/`@monthly`/`@weekly`/`@daily`/`@midnight`/`@hourly` macros; rejects malformed expressions with `ArgumentException`/`FormatException`; shifts spring-forward skipped local times to the exact DST transition instant (never skipping a day, coalescing in-gap ticks); and fires fall-back ambiguous local times exactly once on the first chronological occurrence (never double-firing).
3. **AC-3 (Additive Protobuf Contract):** `protos/servicebroker/v1/broker.proto` adds the 5 unary RPCs (`UpsertRecurringSchedule`, `PauseRecurringSchedule`, `ResumeRecurringSchedule`, `TriggerRecurringSchedule`, `DeleteRecurringSchedule`) and messages using strictly new field/RPC identifiers without altering any existing message or RPC.
4. **AC-4 (Schema v4 & Zero-DDL Production Parity):** `TopologyModel.CurrentSchemaVersion == 4`, `[sb].[RecurringSchedules]` uses `PK ([ScheduleKey])`, `[Origin] TINYINT NOT NULL DEFAULT (0)` (`0 = Grpc`, `1 = Manual`), filtered unique index `UX_{schema}_RecurringSchedules_ConversationHandle` (`WHERE [ConversationHandle] IS NOT NULL`), and listing index `IX_{schema}_RecurringSchedules_IsPaused_NextFireTimeUtc` (including `[Origin]`); `AutoCreate` upgrades Schema v3 -> v4 idempotently; `ValidateOnly` verifies both the table and both indexes read-only without executing DDL; and `TopologyScriptGenerator` emits idempotent DDL plus `GRANT SELECT, INSERT, UPDATE, DELETE ON [{schema}].[RecurringSchedules]` for `sb_service_runtime` with zero DDL permissions.
5. **AC-5 (Zero-Polling Atomic Fire-and-Rearm):** `ScheduledMessageWorker` handles recurring `DialogTimer` wakeups on `[sb].[q_scheduler]` inside a **single SQL transaction** that locks the row PK-first, evaluates misfire/next-fire via `TimeProvider`, clones the canonical envelope with a fresh UUIDv7 `MessageId`, updated `SentAt`/`ExpiresAt` (from `TimeToLiveMs`), and `sb-recurring-schedule-key`/`sb-recurring-fire-time-utc` headers, dispatches via `IBrokerMessageDispatcher` (`Send` or multicast `Publish`), updates `LastFireTimeUtc`/`TotalFireCount`/`NextFireTimeUtc`, and re-arms `BEGIN CONVERSATION TIMER` on the same open dialog handle (clamped to `1..int.MaxValue` seconds). Zero table polling and zero `END CONVERSATION WITH CLEANUP` anywhere in runtime code.
6. **AC-6 (Misfire Policies):** When `nowUtc - storedNextFireUtc > RecurringMisfireGracePeriod`: `RecurringMisfirePolicy.SkipMissed` skips dispatch, advances `NextFireTimeUtc` strictly after `nowUtc`, re-arms the timer, and records `servicebroker.recurring.misfires_skipped`; `RecurringMisfirePolicy.FireOnceIfMissed` dispatches exactly once now, increments `TotalFireCount`, advances `NextFireTimeUtc` strictly after `nowUtc`, and re-arms the timer.
7. **AC-7 (Idempotent Multi-Replica Upsert, Origin Isolation & Operator Pause Preservation):** 8+ concurrent replicas upserting the same `ScheduleKey` converge atomically (`UPDLOCK, HOLDLOCK`) onto exactly 1 row and 1 active timer with zero duplicate dispatches and zero leaked dialogs; updating an already-paused schedule (`IsPaused = 1`) updates its definition while preserving `IsPaused = 1`; gRPC `UpsertRecurringSchedule` targeting an existing `Manual` schedule fails closed with `StatusCode.FailedPrecondition` (`RecurringScheduleOriginConflictException`), while manual `POST` rejects any existing key (`409 Conflict`) and manual `PUT` rejects any `Grpc` schedule (`403 Forbidden`); superseded timer dialogs close asynchronously in an autonomous transaction (zero AB-BA SQL 1205 deadlocks).
8. **AC-8 (`NEW_BROKER` Recovery):** On `BrokerGuidChanged == true`, `TopologyProvisioner` clears `[ConversationHandle] = NULL` on `[sb].[RecurringSchedules]` without deleting schedule definitions, and `ScheduledMessageWorker` automatically reconciles and re-arms active schedules with `ConversationHandle IS NULL` on startup.
9. **AC-9 (Pause, Resume, Trigger Now & Delete Semantics):** `Pause` stops future firings and closes the timer dialog; `Resume` computes the next future occurrence and arms a fresh timer; `TriggerNow` works for both active and paused schedules, dispatching one immediate instance with fresh UUIDv7 `MessageId` and incrementing `TotalFireCount` without disturbing `NextFireTimeUtc` or pause state; `Delete` removes the row and closes the active timer dialog.
10. **AC-10 (gRPC Security & ACL Enforcement):** When `GrpcSecurityOptions.Mode != None`, `UpsertRecurringSchedule` requires BOTH `AllowManageRecurringSchedules` matching `ScheduleKey` (case-insensitive glob) AND `AllowScheduleSend` (for target endpoint) or `AllowSchedulePublish` (for all message type URNs). `Pause`, `Resume`, `Trigger`, and `Delete` require `AllowManageRecurringSchedules` matching `ScheduleKey`. Denials return generic `PermissionDenied` and record `servicebroker.authz.denied`. `Aspire.Hosting` `WithApiKeyAuth(..., allowAllOperations: true)` grants `AllowManageRecurringSchedules = ["*"]`.
11. **AC-11 (Client SDK & Startup Declarations):** `AddServiceBrokerClient(...)` automatically registers `IRecurringMessageScheduler` as `Singleton`. `IServiceBrokerClientConfigurator.AddRecurringSend<TMessage>` and `AddRecurringPublish<TMessage>` validate `ScheduleKey`, `CronExpression`, `TimeZoneId`, `TimeToLive`, and duplicate keys fail-fast at configuration build time and execute idempotent upserts on `ServiceBrokerClientHostedService.StartAsync` (including 0-endpoint producer-only hosts).
12. **AC-12 (`ITestHarness` Virtual-Time Parity):** `ServiceBroker.Net.Testing` implements in-memory recurring scheduling driven deterministically by `TimeProvider.CreateTimer`, exposing `ITestHarness.RecurringScheduler` and `GetActiveRecurringScheduleCount()`, supporting `Upsert`, `Pause`, `Resume`, `TriggerNow`, `Delete`, DST transitions, `SkipMissed` vs `FireOnceIfMissed`, and full `Sent`/`Published`/`Consumed` probe observation with zero Docker.
13. **AC-13 (Management REST API, Manual CRUD, Origin Isolation, RBAC & Redaction):** `GET /api/v1/recurring` (`Viewer`) returns schedules ordered by `(IsPaused, NextFireTimeUtc)` including `origin` (`Grpc` vs `Manual`) with payloads and sensitive headers strictly redacted unless `ManagementOptions.EnablePayloadInspection == true` AND caller holds `PayloadReader`. `POST /api/v1/recurring` (`Operator`) creates a `Manual` schedule (`201 Created`, `Location: /api/v1/recurring/{key}`, `409 Conflict` if key exists for either origin, `400 Bad Request` on invalid input). `PUT /api/v1/recurring/{key}` (`Operator`) updates an existing `Manual` schedule (`200 OK`, preserving `IsPaused` and preserving stored `Payload`/`Headers` when omitted/`null`), returning `403 Forbidden` for `Grpc` schedules, `404 Not Found` for unknown keys, and `400 Bad Request` on invalid input. `POST /api/v1/recurring/{key}/pause`, `/resume`, `/trigger`, and `DELETE /api/v1/recurring/{key}` apply to **both** `Grpc` and `Manual` origins, require `Operator`, enforce CSRF protection, emit structured audit logs (`EventId 6106`, target `recurring:{key}` with zero payload/header logging across `POST`/`PUT`/`DELETE`), block with `403` in `ReadOnlyMode`, and return `404 ProblemDetails` for unknown keys. `GET /api/v1/auth/me` exposes `canManageRecurringSchedules` and `GET /api/v1/diagnostics/overview` exposes `activeRecurringScheduleCount`.
14. **AC-14 (Monitoring WebUI Panel, Manual Create/Edit Modal & Strict CSP):** `monitoring.html` adds the `Recurring` KPI tile and `Recurring Schedules` tab displaying `ScheduleKey`, `Origin` (`gRPC` / `Manual` badge), CRON expression, timezone, misfire policy, target/type, `Active`/`Paused` badge, `NextFireTimeUtc`, `LastFireTimeUtc`, `TotalFireCount`, redacted/inspected payload, a capability-gated `+ Create Manual Schedule` header button, an `Edit` row button rendered strictly for `Manual` rows (never for `Grpc` rows), and capability-gated `Pause`/`Resume`/`Trigger Now`/`Delete` controls for **both** origins. The accessible Create/Edit Manual Schedule modal enforces client JSON validation, surfaces server `ProblemDetails` errors, and preserves existing redacted `Payload`/`Headers` when left blank during Edit mode (`payloadRedacted == true`), all under strict SHA-256 CSP and zero inline event handlers.
15. **AC-15 (Live Browser E2E via Headed Chrome DevTools MCP):** Headed Chrome DevTools MCP verification against live SQL Server + `ServiceBroker.Net.Service` confirms zero console errors, zero CSP violations, both `gRPC` and `Manual` rows with proper origin badges, absence of `Edit` on `gRPC` rows, payload redaction (`[REDACTED]`), Create modal + duplicate-key `409` error + Edit modal (preserving redacted payload), RBAC gating across `Viewer`/`Operator`/`ReadOnlyMode`, and live `Pause` -> `Trigger Now` -> `Resume` -> `Delete` execution across both origins.
16. **AC-16 (Documentation & Package READMEs):** Root `README.md`, `docs/developer-guide.md`, `docs/configuration-and-security-reference.md`, `docs/operations-runbook.md`, and `src/ServiceBroker.Net.{Abstractions,Client,Testing}/README.md` document Feature #20 (including `RecurringScheduleOrigin`, manual WebUI Create/Edit vs immutable gRPC definitions, `POST`/`PUT` endpoints, and redaction-safe editing) with NuGet-safe absolute GitHub URLs and zero third-party trademarks.
17. **AC-17 (Full Release Gate & Architecture Guards):** `dotnet format --verify-no-changes`, Release build (`0 Warning(s), 0 Error(s)`), all 7 packable `.nupkg` builds, `ArchitectureGuardTests` (including zero `WITH CLEANUP` and namespace DAGs), Unit tests, and SQL Server Integration tests all pass.
18. **AC-18 (Parallel Dual Review & Status Closure):** Parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major); `docs/fullfeature/20/README.md`, `docs/fullfeature/20-recurring-cron-scheduling.md`, and `docs/fullfeature/README.md` are marked Done.

---

## 3. Architectural Decisions & Trade-Offs (`D1` – `D10`)

### D1. Zero-Dependency Pure C# 14 `CronExpression` in `ServiceBroker.Net.Abstractions` (Q1)
- **Decision:** Implement `ServiceBroker.Net.Messaging.CronExpression` directly in `ServiceBroker.Net.Abstractions` using bitmask field matching (`ulong` masks for seconds/minutes/hours/day-of-month/month/day-of-week) and `TimeZoneInfo` DST helpers.
- **Rationale:** Zero new NuGet dependencies across all 7 packages; single source of truth shared identically by `Client`, `Service`, and `Testing`; explicit DST handling that never skips a day on spring-forward (`IsInvalidTime` shifts to transition instant, coalescing in-gap ticks) and never double-fires on fall-back (`IsAmbiguousTime` fires once on the first chronological occurrence).

### D2. Filtered Unique Index on `ConversationHandle` & `DATETIME2(3)` UTC Columns (Q5)
- **Decision:** Define `[sb].[RecurringSchedules]` with `DATETIME2(3)` UTC timestamp columns (matching all 6 existing `[sb].*` metadata tables), `TimeToLiveMs BIGINT NULL` for accurate per-firing `ExpiresAt`, and a **filtered unique index** `UX_{schema}_RecurringSchedules_ConversationHandle` (`WHERE [ConversationHandle] IS NOT NULL`) instead of a standard `UNIQUE` constraint.
- **Rationale:** SQL Server standard `UNIQUE` allows only one `NULL` row per table, which would crash whenever two schedules are paused simultaneously (`ConversationHandle = NULL`). A filtered unique index enforces 1:1 active timer uniqueness while permitting unlimited paused rows.

### D3. Zero-Deadlock Timer Lifecycle (Two-Transaction Superseded Dialog Cleanup + Same-Dialog Rearm)
- **Decision:**
  - On `DialogTimer` firing (`ScheduledMessageWorker`): execute lookup (PK-first), misfire evaluation, envelope cloning, message dispatch (`IBrokerMessageDispatcher`), metadata update, and `BEGIN CONVERSATION TIMER (@timerHandle) TIMEOUT = @clampedSeconds` on the **same open dialog handle** inside **one SQL transaction**.
  - On `Upsert` / `Pause` / `Delete` (`RecurringScheduleService`): never call `END CONVERSATION @oldHandle` inside the transaction that locks `[sb].[RecurringSchedules]`. On active `Upsert`, open and arm a **fresh** dialog handle `@newHandle` inside Transaction 1, commit, and close `@oldHandle` best-effort in an autonomous Transaction 2 (`TryEndConversationIgnoringDialogErrorsAsync`, 5s bounded timeout unlinked from caller cancellation).
- **Rationale:** Completely eliminates AB-BA SQL 1205 deadlocks between `ScheduledMessageWorker` (locks Dialog -> Table) and control-plane RPCs (locks Table -> Dialog), while guaranteeing zero leaked dialogs even if Transaction 2 fails (the worker cleans up any orphaned handle when it wakes).

### D4. Dedicated Singleton `IRecurringMessageScheduler` (Q2)
- **Decision:** Register `IRecurringMessageScheduler` as a **`Singleton`** service in `AddServiceBrokerClient(...)` without inheriting it on `IBus`.
- **Rationale:** Recurring schedules are stateless control-plane declarations (never buffered in `ConsumeContext`), keeping `IBus` focused (ISP) and preserving `EnablePackageValidation` binary compatibility for external `IBus` mocks.

### D5. Idempotent Upsert Preserves `IsPaused` State (Q3)
- **Decision:** `UpsertRecurringSchedule` with `UPDLOCK, HOLDLOCK` inserts new schedules as `IsPaused = 0` (active), and when updating an existing schedule preserves its current `IsPaused` flag (`1` stays paused with updated definition; `0` updates definition and re-arms immediately).
- **Rationale:** Multi-replica pod startups and rolling deployments converge safely without silently unpausing schedules paused by operators during incident response.

### D6. Strictly Broker-Side (Zero Outbox / EF Core Coupling)
- **Decision:** Do not modify `ServiceBroker.Net.Outbox.Abstractions` or `ServiceBroker.Net.EntityFrameworkCore`.
- **Rationale:** Outbox stores per-business-transaction domain events/delayed commands; recurring CRON schedules are cluster-wide idempotent declarations managed directly by `ServiceBroker.Net.Service`.

### D7. URL-Safe `ScheduleKey` Allowlist (`^[a-zA-Z0-9][a-zA-Z0-9._:\-]{0,127}$`)
- **Decision:** Enforce a strict 1..128 character allowlist (`[a-zA-Z0-9]` followed by `[a-zA-Z0-9._:\-]`, no slashes, whitespace, or control chars) via shared `RecurringScheduleKeyValidator` in `ServiceBroker.Net.Abstractions`.
- **Rationale:** Guarantees safe single-segment REST URL routing (`/api/v1/recurring/{key}/pause`), clean audit targets, SQL-safe keys, and predictable case-insensitive ACL glob matching.

### D8. `MisfireGracePeriod` Distinguishing Jitter from Outage (Q5)
- **Decision:** Add `SqlServerTransportOptions.RecurringMisfireGracePeriod` (default `TimeSpan.FromSeconds(60)`, range `1s..24h`). A wakeup with `nowUtc - storedNextFireUtc <= grace` fires normally; wakeups exceeding `grace` apply `SkipMissed` (skip + advance) or `FireOnceIfMissed` (fire once + advance). Early wakeups (`nowUtc < storedNextFireUtc`, e.g., after `int.MaxValue` clamping) re-arm remaining seconds without firing.
- **Rationale:** Normal 1–2s SQL Service Broker timer granularity must never cause `SkipMissed` to drop on-time executions.

### D9. `NEW_BROKER` Safety & Startup Orphan Timer Reconciliation
- **Decision:** On `BrokerGuidChanged == true`, `TopologyProvisioner.PurgeBrokerStateTablesAsync` resets `UPDATE [sb].[RecurringSchedules] SET [ConversationHandle] = NULL` (preserving all schedule definitions instead of deleting them). On startup, `ScheduledMessageWorker` executes a one-time `ReconcileOrphanedRecurringTimersAsync` pass that arms fresh dialogs for any active (`IsPaused = 0`) rows with `ConversationHandle IS NULL`.
- **Rationale:** Database restores (`SET NEW_BROKER`) automatically recover active recurring schedules on broker startup with zero manual re-registration and zero runtime polling.

### D10. Schedule Origin Isolation (`Grpc` vs `Manual`) & Redaction-Safe Manual Edits
- **Decision:** Tag every row in `[sb].[RecurringSchedules]` with `[Origin] TINYINT NOT NULL DEFAULT (0)` (`RecurringScheduleOrigin.Grpc = 0`, `RecurringScheduleOrigin.Manual = 1`). Enforce strict cross-origin edit immutability:
  - **gRPC-defined schedules (`Grpc`)**: editable only via gRPC `UpsertRecurringSchedule`; `PUT /api/v1/recurring/{key}` returns `403 Forbidden`, and the WebUI omits the `Edit` button.
  - **Manually created schedules (`Manual`)**: created via `POST /api/v1/recurring` (`409 Conflict` if `ScheduleKey` already exists for either origin) and editable via `PUT /api/v1/recurring/{key}` and the WebUI Edit modal. gRPC `UpsertRecurringSchedule` targeting an existing `Manual` schedule fails closed with `StatusCode.FailedPrecondition` (`RecurringScheduleOriginConflictException`) to prevent accidental overwrite.
  - **Shared operational controls**: `Inspect`, `Pause`, `Resume`, `Trigger Now`, and `Delete` apply equally to both `Grpc` and `Manual` origins.
  - **Redaction-safe partial `PUT`**: `UpdateManualRecurringScheduleRequest.Payload` and `Headers` are nullable/optional; when `null`, the server preserves the stored envelope payload/headers verbatim so an `Operator` without `PayloadReader` (or with `EnablePayloadInspection = false`) can safely update CRON/timezone/misfire/target/TTL without clobbering redacted payloads.
- **Rationale:** Prevents application deployments and operator edits from silently overwriting each other while giving operations teams safe self-service scheduling without weakening `NFR-011` payload redaction.

---

## 4. Public API, Proto, Schema, Management, Metrics & ACL Surface

### 4.1 `ServiceBroker.Net.Abstractions`

```csharp
namespace ServiceBroker.Net.Messaging;

public enum RecurringMisfirePolicy
{
    SkipMissed = 0,
    FireOnceIfMissed = 1,
}

public enum RecurringScheduleOrigin
{
    Grpc = 0,
    Manual = 1,
}

public sealed record RecurringScheduleHandle(
    string ScheduleKey,
    DateTimeOffset? NextFireTimeUtc,
    bool IsPaused);

public sealed class RecurringScheduleOptions
{
    public const string DefaultTimeZoneId = "UTC";

    public string TimeZoneId { get; set; } = DefaultTimeZoneId;
    public RecurringMisfirePolicy MisfirePolicy { get; set; } = RecurringMisfirePolicy.SkipMissed;
    public string? PartitionKey { get; set; }
    public TimeSpan? TimeToLive { get; set; }
    public IDictionary<string, string> Headers { get; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
}

public interface IRecurringMessageScheduler
{
    Task<RecurringScheduleHandle> UpsertRecurringSendAsync<TMessage>(
        string scheduleKey,
        string endpointName,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    Task<RecurringScheduleHandle> UpsertRecurringPublishAsync<TMessage>(
        string scheduleKey,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    Task<bool> PauseRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);
    Task<bool> ResumeRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);
    Task<Guid?> TriggerRecurringNowAsync(string scheduleKey, CancellationToken cancellationToken = default);
    Task<bool> DeleteRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);
}

public sealed class CronExpression
{
    public const int MaxExpressionLength = 128;

    public string RawExpression { get; }
    public bool HasSecondsField { get; }

    public static CronExpression Parse(string expression);
    public static bool TryParse(string? expression, [NotNullWhen(true)] out CronExpression? result);
    public DateTimeOffset? GetNextOccurrence(DateTimeOffset afterUtc, TimeZoneInfo timeZone);
}
```

- **Headers (`ServiceBrokerHeaders`):**
  - `RecurringScheduleKey = "sb-recurring-schedule-key"`
  - `RecurringFireTimeUtc = "sb-recurring-fire-time-utc"`
- **Management DTOs (`ServiceBroker.Net.Management`):**
  - `RecurringScheduleDto` (includes `Origin`), `RecurringSchedulesResponse`, `RecurringScheduleActionResponse`, `TriggerRecurringScheduleResponse`, `DeleteRecurringScheduleResponse`, `CreateManualRecurringScheduleRequest`, `UpdateManualRecurringScheduleRequest`
  - Trailing defaulted additions: `ManagementCapabilitiesDto(..., bool CanManageRecurringSchedules = false)`, `PipelineOverviewDto(..., long ActiveRecurringScheduleCount = 0)`
- **Telemetry (`ServiceBrokerDiagnostics` & `ServiceBrokerMetrics`):**
  - Operations: `UpsertRecurringSchedule`, `PauseRecurringSchedule`, `ResumeRecurringSchedule`, `TriggerRecurringSchedule`, `DeleteRecurringSchedule`, `FireRecurringSchedule`
  - Tags: `ServiceBrokerRecurringScheduleKey = "servicebroker.recurring.schedule_key"`, `ServiceBrokerRecurringTriggerKind = "servicebroker.recurring.trigger_kind"` (`"timer"`, `"manual"`, `"misfire_catchup"`)
  - Counters: `servicebroker.recurring.upserted`, `servicebroker.recurring.fired`, `servicebroker.recurring.misfires_skipped`, `servicebroker.recurring.paused`, `servicebroker.recurring.resumed`, `servicebroker.recurring.deleted`

### 4.2 `ServiceBroker.Net.Client` & `ServiceBroker.Net.Testing`

```csharp
// ServiceBroker.Net.Client.Configuration.IServiceBrokerClientConfigurator
IServiceBrokerClientConfigurator AddRecurringSend<TMessage>(
    string scheduleKey,
    string endpointName,
    string cronExpression,
    TMessage message,
    Action<RecurringScheduleOptions>? configure = null)
    where TMessage : class;

IServiceBrokerClientConfigurator AddRecurringPublish<TMessage>(
    string scheduleKey,
    string cronExpression,
    TMessage message,
    Action<RecurringScheduleOptions>? configure = null)
    where TMessage : class;

// ServiceBroker.Net.Testing.ITestHarness
IRecurringMessageScheduler RecurringScheduler { get; }
int GetActiveRecurringScheduleCount();
```

### 4.3 gRPC ACLs (`EndpointAclRule`) & Management REST API

- **gRPC ACL (`ServiceBroker:Security:Grpc:Policies[i]`):**
  - `AllowManageRecurringSchedules: List<string>` (case-insensitive glob against `ScheduleKey`).
  - `UpsertRecurringSchedule` requires BOTH `AllowManageRecurringSchedules` AND `AllowScheduleSend` / `AllowSchedulePublish`.
- **Management REST API (`/api/v1/recurring`):**
  - `GET /api/v1/recurring?maxCount=50` — `Viewer` (`PayloadReader` + `EnablePayloadInspection` required for unredacted payloads/headers).
  - `POST /api/v1/recurring` — `Operator` (`ReadOnlyMode` blocked with `403`, CSRF-protected, audited as `recurring:{key}`; creates a `Manual` schedule, `201 Created` with `Location`, `409 Conflict` on duplicate key across both origins).
  - `PUT /api/v1/recurring/{key}` — `Operator` (`ReadOnlyMode` blocked with `403`, CSRF-protected, audited as `recurring:{key}`; edits a `Manual` schedule only, preserving `IsPaused` and preserving redacted `Payload`/`Headers` when `null`, `403 Forbidden` on `Grpc` schedules, `404 Not Found` on unknown keys).
  - `POST /api/v1/recurring/{key}/pause` — `Operator` (`ReadOnlyMode` blocked with `403`, CSRF-protected, audited; applies to both `Grpc` and `Manual`).
  - `POST /api/v1/recurring/{key}/resume` — `Operator` (`ReadOnlyMode` blocked with `403`, CSRF-protected, audited; applies to both `Grpc` and `Manual`).
  - `POST /api/v1/recurring/{key}/trigger` — `Operator` (`ReadOnlyMode` blocked with `403`, CSRF-protected, audited; applies to both `Grpc` and `Manual`).
  - `DELETE /api/v1/recurring/{key}` — `Operator` (`ReadOnlyMode` blocked with `403`, CSRF-protected, audited; applies to both `Grpc` and `Manual`).

---

## 5. Execution Rules, 5-Wave Plan & Risk Matrix

1. **Sequential Execution (`Workspace: "inherit"`):** Waves 1–4 execute sequentially via `dotnet-implementer` in `Workspace: "inherit"` so every wave gate builds and tests cleanly before the next wave begins. *(Within Wave 3, Client/Testing and gRPC ACLs touch disjoint files and could be parallelized only if explicitly requested, though sequential execution keeps gates deterministic.)*
2. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage, commit, or `.gitignore` any local agent/skill files (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`).

| Wave | Plan Document | Executor | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-contracts-proto-and-cron-evaluator.md`](./wave-1-contracts-proto-and-cron-evaluator.md) | `dotnet-implementer` | `Abstractions` contracts, `CronExpression`, headers/metrics/DTOs, `broker.proto`, exhaustive CRON + DST unit tests. | Format + Release Build + Unit Tests |
| **Wave 2** | [`wave-2-schema-v4-store-and-timer-engine.md`](./wave-2-schema-v4-store-and-timer-engine.md) | `dotnet-implementer` | Schema v4 DDL/indexes/`ValidateOnly`/grants, `SqlRecurringScheduleStore`, `RecurringScheduleService`, `ScheduledMessageWorker` atomic fire-and-rearm, Unit + SQL Integration tests. | Format + Release Build + Unit + SQL Integration Tests |
| **Wave 3** | [`wave-3-client-sdk-grpc-acls-and-testing.md`](./wave-3-client-sdk-grpc-acls-and-testing.md) | `dotnet-implementer` | gRPC ACLs + handlers, Aspire wildcard ACL update, Client `IRecurringMessageScheduler` + startup declarations, `ITestHarness` virtual-time recurring engine, Unit + E2E gRPC Integration tests. | Format + Release Build + Unit (both test projects) + SQL Integration Tests |
| **Wave 4** | [`wave-4-management-api-webui-and-live-e2e.md`](./wave-4-management-api-webui-and-live-e2e.md) | `dotnet-implementer` + Chrome DevTools MCP | Management REST endpoints/RBAC/audit/redaction, `monitoring.html` `Recurring Schedules` panel (strict SHA-256 CSP), Management tests + headed Chrome DevTools MCP live E2E. | Format + Release Build + Unit + SQL Integration + Live Browser E2E (`0` console errors) |
| **Wave 5** | [`wave-5-docs-readmes-and-dual-review.md`](./wave-5-docs-readmes-and-dual-review.md) | `dotnet-implementer` + Dual Reviewers (read-only) | Docs & package READMEs, full Release gate, 7-package `.nupkg` audit, trademark/link/LF audit, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` (`PASS`), status closure. | Full Release Gate + 7-Package Audit + Dual `PASS` |

### Risk Matrix

| Risk | Mitigation |
| :--- | :--- |
| Multiple paused schedules violating `UNIQUE(ConversationHandle)` | Use SQL Server **filtered unique index** `WHERE [ConversationHandle] IS NOT NULL` (`D2`). |
| AB-BA SQL 1205 deadlocks between `ScheduledMessageWorker` and `Upsert`/`Pause`/`Delete` | Open fresh dialog on `Upsert`, commit table update first, close superseded/paused/deleted dialogs asynchronously in a separate bounded transaction (`D3`). |
| Normal 1–2s SQL timer jitter triggering `SkipMissed` | Guard misfire classification with `RecurringMisfireGracePeriod` (default `60s`, `D8`). |
| DST spring-forward skipping a daily job or fall-back double-firing | Shift invalid spring-forward wall times to the exact transition instant (coalescing in-gap ticks) and fire ambiguous fall-back times once on the first chronological offset; test against real IANA & Windows zones (`D1`). |
| Multi-replica startup race creating duplicate timers or unpausing an SRE-paused schedule | Lock by PK `[ScheduleKey]` with `UPDLOCK, HOLDLOCK`, preserve `IsPaused = 1` on upsert, and test with 8 concurrent replicas (`D5`). |
| `SET NEW_BROKER` invalidating recurring timer handles | Reset `ConversationHandle = NULL` (preserving schedule rows) in `TopologyProvisioner` and reconcile active `NULL`-handle schedules on `ScheduledMessageWorker` startup (`D9`). |
| Stale `traceparent` or expired `ExpiresAt` replayed on every tick | Clone template envelope with fresh UUIDv7 `MessageId`, fresh `CorrelationId`, stripped template trace headers, fresh `SentAt`, and `ExpiresAt = fireTimeUtc + TimeToLiveMs`. |
| Payload leakage or CSP regression on WebUI | Enforce `EnablePayloadInspection && PayloadReader` on `GET /api/v1/recurring`, keep single `<script>` block with zero inline event handlers, and verify via headed Chrome DevTools MCP. |
| Unauthorized target escalation via `UpsertRecurringSchedule` | Authorize BOTH `AllowManageRecurringSchedules` (on `ScheduleKey`) AND `AllowScheduleSend`/`AllowSchedulePublish` (on target endpoint or message type URNs) before handler execution. |
| Cross-origin overwrite between gRPC code definitions and manual WebUI schedules | Persist `[Origin]` (`Grpc = 0`, `Manual = 1`); reject `PUT` on `Grpc` rows (`403 Forbidden`), reject `POST` on any existing key (`409 Conflict`), reject gRPC `UpsertRecurringSchedule` on `Manual` rows (`StatusCode.FailedPrecondition`), and hide `Edit` button for `Grpc` rows in WebUI (`D10`). |
| Editing a manual schedule when payload is redacted silently wiping stored payload/headers | Make `Payload` and `Headers` nullable/optional on `UpdateManualRecurringScheduleRequest`; when `null`, preserve existing stored values verbatim, and leave modal fields blank with explicit preserve hint when `payloadRedacted == true` (`D10`). |

---

## 6. Open Decisions for Sign-Off (`Q1` – `Q5`)

1. **Q1:** Approve zero-dependency pure C# 14 `CronExpression` in `ServiceBroker.Net.Abstractions` (with spring-forward shift to transition instant + fall-back single fire on first chronological offset) vs. external MIT `Cronos` NuGet?
2. **Q2:** Approve keeping `IRecurringMessageScheduler` as a dedicated `Singleton` service (plus `ITestHarness.RecurringScheduler`) rather than inheriting it on `IBus`?
3. **Q3:** Approve preserving operator `IsPaused = 1` when `UpsertRecurringSchedule` updates an existing `ScheduleKey`?
4. **Q4:** Approve explicit `cfg.AddRecurringSend<TMessage>(...)` + `cfg.AddRecurringPublish<TMessage>(...)` on `IServiceBrokerClientConfigurator` vs. overloaded `cfg.AddRecurringSchedule<TMessage>(...)`?
5. **Q5:** Approve `SqlServerTransportOptions.RecurringMisfireGracePeriod = 60s` default and `DATETIME2(3)` UTC columns + filtered unique index on `[sb].[RecurringSchedules]`?
