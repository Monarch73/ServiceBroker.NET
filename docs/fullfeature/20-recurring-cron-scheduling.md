# 20 — Recurring CRON Scheduling & WebUI Management

| Field | Value |
| :--- | :--- |
| **Status** | **Done** |
| **Priority** | **#20** (`v6.x` Adoption & Ecosystem) |
| **Estimated Adoption Multiplier** | **8 / 10** — Attracts `.NET` + SQL Server teams currently relying on SQL-polling background job schedulers by delivering zero-polling, ACID, MIT-licensed recurring CRON schedules with an RBAC WebUI. |
| **Relative Effort** | `S–M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, `ServiceBroker.Net.Testing`, `protos/servicebroker/v1/broker.proto`. |
| **Dependencies** | [`03-message-scheduling.md`](./03-message-scheduling.md), [`04-grpc-auth-and-endpoint-acls.md`](./04-grpc-auth-and-endpoint-acls.md), [`06-authenticated-management-and-rbac.md`](./06-authenticated-management-and-rbac.md); complements [`13-job-consumers.md`](./13-job-consumers.md). |
| **Breaking-Change Risk** | Low (additive RPCs, additive `[sb].[RecurringSchedules]` metadata table + Schema v4 DDL/grants in `TopologyProvisioner` / `TopologyScriptGenerator`, additive gRPC ACL, and additive WebUI panel). |

---

## 1. Problem & Ecosystem Adoption Gap

Feature [`03`](./03-message-scheduling.md) delivers durable one-shot delayed messages (`IMessageScheduler`) backed by native SQL Server `BEGIN CONVERSATION TIMER`. However, everyday enterprise workloads — nightly billing, ledger reconciliation, digest notifications, stale-data sweeps, and periodic sync triggers — require **recurring CRON schedules** with timezone awareness, misfire handling, pause/resume controls, and manual "Trigger Now" operations.

Today, `.NET` + SQL Server teams needing recurring schedules typically adopt separate SQL-polling background job schedulers that introduce continuous table-polling contention, deadlock spikes, or commercial licensing tiers for operational features. Extending `ServiceBroker.Net.Service`'s existing timer engine with native recurring CRON schedules gives those teams a **zero-polling, 100% MIT-licensed** alternative with built-in RBAC WebUI visibility and dead-letter replay.

---

## 2. Architecture & SQL Service Broker Design

Reuse **native SQL Server Service Broker `BEGIN CONVERSATION TIMER`** on `[sb].[q_scheduler]` and `ScheduledMessageWorker` — zero background table polling!

1. **Dedicated `[sb].[RecurringSchedules]` Metadata Table (Schema v4):**
   - `ScheduleKey` (`nvarchar(128) PK`) — deterministic caller-assigned identifier enabling idempotent multi-replica upserts.
   - `ConversationHandle` (`uniqueidentifier NULL`, filtered unique index `WHERE [ConversationHandle] IS NOT NULL`) — active timer conversation handle on `[sb].[q_scheduler]`.
   - `Origin` (`tinyint NOT NULL DEFAULT 0`) — `0 = Grpc` (code-defined, immutable to WebUI edits), `1 = Manual` (created and editable via Management API / WebUI).
   - `CronExpression` (`nvarchar(128) NOT NULL`) — 5-field standard CRON (or optional 6-field with leading seconds).
   - `TimeZoneId` (`nvarchar(128) NOT NULL`) — IANA or Windows timezone identifier resolved via `TimeZoneInfo`.
   - `MisfirePolicy` (`tinyint NOT NULL`) — `0 = SkipMissed` (default), `1 = FireOnceIfMissed`.
   - `OperationKind` (`tinyint NOT NULL`) — `0 = Send`, `1 = Publish`.
   - `TargetEndpoint` (`nvarchar(128) NULL`), `PartitionKey` (`nvarchar(256) NULL`), `MessageTypesJson` (`nvarchar(max) NULL`), `EnvelopeJsonUtf8` (`varbinary(max) NOT NULL`).
   - `IsPaused` (`bit NOT NULL DEFAULT 0`), `NextFireTimeUtc` (`datetimeoffset NULL`), `LastFireTimeUtc` (`datetimeoffset NULL`), `TotalFireCount` (`bigint NOT NULL DEFAULT 0`).
   - `CreatedAtUtc` (`datetimeoffset NOT NULL`), `UpdatedAtUtc` (`datetimeoffset NOT NULL`), `RowVersion` (`rowversion NOT NULL`).
   - Indexed on `(IsPaused, NextFireTimeUtc)` for Management API listing.

2. **Deterministic CRON & DST-Safe Evaluation:**
   - Pure, `TimeProvider`-backed CRON evaluator computing the next UTC fire time from `CronExpression` + `TimeZoneInfo`:
     - Handles DST spring-forward skipped local times (advances cleanly to the next valid instant).
     - Handles DST fall-back ambiguous local times (fires once on the first/standard offset deterministically without double-firing).
   - Zero reliance on `DateTimeOffset.UtcNow` inside schedule calculations so unit tests run deterministically with `FakeTimeProvider`.

3. **Atomic Fire-and-Rearm (`ScheduledMessageWorker`):**
   - On `DialogTimer` wakeup targeting a recurring schedule row, inside **one SQL transaction**:
     1. Load `[sb].[RecurringSchedules]` row (`UPDLOCK, ROWLOCK`); if missing or `IsPaused = 1`, end the timer conversation cleanly and commit.
     2. Compute `nextFireUtc` strictly after the current time honoring `MisfirePolicy` (`SkipMissed` jumps to next future tick; `FireOnceIfMissed` fires once now and schedules the next future tick).
     3. Clone the stored canonical envelope with a **fresh `MessageId`** (`Guid.CreateVersion7()`), updated `SentAt` / `ExpiresAt`, and headers `sb-recurring-schedule-key` and `sb-recurring-fire-time-utc`.
     4. Dispatch via `IBrokerMessageDispatcher` (`Send` or multicast `Publish`).
     5. Update `LastFireTimeUtc`, increment `TotalFireCount`, store `NextFireTimeUtc`, and re-arm the conversation timer (`BEGIN CONVERSATION TIMER @handle TIMEOUT = @clampedSeconds`).
   - Never call `END CONVERSATION WITH CLEANUP`.

4. **Idempotent Multi-Replica Upsert:**
   - `UpsertRecurringSchedule` keys strictly on `ScheduleKey` so N worker replicas starting simultaneously converge on exactly one active timer row without duplicate dispatches.
   - If the schedule definition changes (CRON, timezone, payload, or target), the existing timer is re-armed cleanly inside the same transaction.

---

## 3. Public API, Proto, Security & Management Changes

### `ServiceBroker.Net.Abstractions`
- `ServiceBroker.Net.Messaging.IRecurringMessageScheduler`:
  - `Task<RecurringScheduleHandle> UpsertRecurringSendAsync<TMessage>(string scheduleKey, string endpointName, string cronExpression, TMessage message, Action<RecurringScheduleOptions>? configure = null, CancellationToken ct = default) where TMessage : class`
  - `Task<RecurringScheduleHandle> UpsertRecurringPublishAsync<TMessage>(string scheduleKey, string cronExpression, TMessage message, Action<RecurringScheduleOptions>? configure = null, CancellationToken ct = default) where TMessage : class`
  - `Task<bool> PauseRecurringAsync(string scheduleKey, CancellationToken ct = default)`
  - `Task<bool> ResumeRecurringAsync(string scheduleKey, CancellationToken ct = default)`
  - `Task<Guid?> TriggerRecurringNowAsync(string scheduleKey, CancellationToken ct = default)`
  - `Task<bool> DeleteRecurringAsync(string scheduleKey, CancellationToken ct = default)`
- `RecurringScheduleOptions` (`TimeZoneId = "UTC"`, `MisfirePolicy = RecurringMisfirePolicy.SkipMissed`, `PartitionKey`, `Headers`, `TimeToLive`).
- `RecurringMisfirePolicy` (`SkipMissed = 0`, `FireOnceIfMissed = 1`).
- `RecurringScheduleOrigin` (`Grpc = 0`, `Manual = 1`).
- `RecurringScheduleHandle(string ScheduleKey, DateTimeOffset? NextFireTimeUtc, bool IsPaused)`.
- Header constants in `ServiceBrokerHeaders`: `sb-recurring-schedule-key`, `sb-recurring-fire-time-utc`.

### `ServiceBroker.Net.Client`
- Register `IRecurringMessageScheduler` automatically with `AddServiceBrokerClient(...)`.
- Optional startup declaration helper `cfg.AddRecurringSchedule<TMessage>(...)` executing idempotent upsert on host start.

### `protos/servicebroker/v1/broker.proto`
- Additive unary RPCs on `BrokerService`:
  - `rpc UpsertRecurringSchedule (UpsertRecurringScheduleRequest) returns (UpsertRecurringScheduleResponse);`
  - `rpc PauseRecurringSchedule (RecurringScheduleKeyRequest) returns (RecurringScheduleActionResponse);`
  - `rpc ResumeRecurringSchedule (RecurringScheduleKeyRequest) returns (RecurringScheduleActionResponse);`
  - `rpc TriggerRecurringSchedule (RecurringScheduleKeyRequest) returns (TriggerRecurringScheduleResponse);`
  - `rpc DeleteRecurringSchedule (RecurringScheduleKeyRequest) returns (RecurringScheduleActionResponse);`

### `ServiceBroker.Net.Service`
- **gRPC ACLs (`04`):** Add `AllowManageRecurringSchedules` (supports glob patterns against `ScheduleKey`) plus target validation against `AllowScheduleSend` / `AllowSchedulePublish` for the underlying endpoint or message type URN.
- **Management REST API (`06`):**
  - `GET /api/v1/recurring` (`Viewer`, returns `origin` and metadata-only payloads unless `EnablePayloadInspection = true` and caller holds `PayloadReader`).
  - `POST /api/v1/recurring` (`Operator`, blocked in `ReadOnlyMode`; creates a `Manual` schedule, `201 Created`, `409 Conflict` if key already exists for either origin).
  - `PUT /api/v1/recurring/{key}` (`Operator`, blocked in `ReadOnlyMode`; edits a `Manual` schedule only, preserving `IsPaused` and preserving redacted `Payload`/`Headers` when omitted/`null`; returns `403 Forbidden` for `Grpc` schedules and `404 Not Found` for unknown keys).
  - `POST /api/v1/recurring/{key}/pause` (`Operator`, blocked in `ReadOnlyMode`; applies to both `Grpc` and `Manual`).
  - `POST /api/v1/recurring/{key}/resume` (`Operator`, blocked in `ReadOnlyMode`; applies to both `Grpc` and `Manual`).
  - `POST /api/v1/recurring/{key}/trigger` (`Operator`, blocked in `ReadOnlyMode`; dispatches an immediate instance with fresh `MessageId`; applies to both `Grpc` and `Manual`).
  - `DELETE /api/v1/recurring/{key}` (`Operator`, blocked in `ReadOnlyMode`; applies to both `Grpc` and `Manual`).
- **WebUI (`monitoring.html`):** Add a `Recurring Schedules` panel displaying `ScheduleKey`, `Origin` badge (`gRPC`/`Manual`), CRON expression, timezone, `NextFireTimeUtc`, `LastFireTimeUtc`, `TotalFireCount`, status badge (`Active`/`Paused`), a capability-gated `+ Create Manual Schedule` button, an `Edit` action strictly on `Manual` rows (Create/Edit modal with redaction-safe blank-preserves-existing UX), and capability-gated `Pause`/`Resume`/`Trigger Now`/`Delete` actions for both origins.

### `ServiceBroker.Net.Testing`
- Extend `ITestHarness` with in-memory recurring schedule registration and firing driven deterministically by `FakeTimeProvider`.

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Contracts, Proto & CRON Evaluator:**
   - Add `IRecurringMessageScheduler`, options/handle/enum types, and header constants in `ServiceBroker.Net.Abstractions`.
   - Extend `protos/servicebroker/v1/broker.proto` with additive recurring RPCs.
   - Implement deterministic DST-safe CRON parser/evaluator (`TimeProvider`-backed) with exhaustive unit tests.
2. **Wave 2 — Schema v4 DDL & Atomic Fire-and-Rearm Store (`Service`):**
   - Add `[sb].[RecurringSchedules]` DDL to `TopologyProvisioner`, read-only checks to `ValidateOnly`, and idempotent T-SQL + `sb_service_runtime` grants to `TopologyScriptGenerator`.
   - Implement `SqlRecurringScheduleStore` and integrate atomic fire-and-rearm into `ScheduledMessageWorker` (including multi-replica idempotent upsert).
3. **Wave 3 — Client SDK, gRPC ACLs & `ITestHarness`:**
   - Implement client gRPC calls and `AddRecurringSchedule<TMessage>` startup helper.
   - Wire `AllowManageRecurringSchedules` + target send/publish authorization in gRPC interceptor/handlers.
   - Add `FakeTimeProvider`-driven recurring scheduling to `ServiceBroker.Net.Testing`.
4. **Wave 4 — Management API & WebUI Panel:**
   - Add REST endpoints (`GET`, `POST`, `PUT`, `pause`, `resume`, `trigger`, `DELETE`) with full RBAC, `ReadOnlyMode`, `Grpc` vs `Manual` origin isolation, redaction-safe partial `PUT`, and payload redaction enforcement.
   - Add `Recurring Schedules` view and Create/Edit Manual Schedule modal in `monitoring.html` (strict SHA-256 CSP, zero inline handlers) and run headed Chrome DevTools MCP live E2E verification.
5. **Wave 5 — Docs, Package READMEs & Dual Review:**
   - Update `docs/configuration-and-security-reference.md`, `docs/developer-guide.md`, and affected package READMEs.
   - Run full deterministic gate + parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` reviews.

---

## 5. Risks & Guardrails

- **DST Transitions:** Spring-forward skipped times and fall-back ambiguous times must never cause skipped days or duplicate fires; test explicitly with real IANA/Windows timezone IDs.
- **Timer Bounds:** Clamp `BEGIN CONVERSATION TIMER` timeout to `1..int.MaxValue` seconds (same guard as Feature `03`).
- **Concurrent Multi-Replica Upsert Races:** Guard `ScheduleKey` upsert with `UPDLOCK, HOLDLOCK` / unique PK handling so simultaneous startup across multiple pods never creates duplicate timers.
- **Zero-DDL Production Parity:** `ValidateOnly` verifies `[sb].[RecurringSchedules]` and its index without executing DDL; `TopologyScriptGenerator` emits complete idempotent SQL and minimal `sb_service_runtime` grants.
- **Payload Redaction:** Never expose raw message bodies on `GET /api/v1/recurring` unless `EnablePayloadInspection = true` and the caller has `PayloadReader`.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | 5-field & 6-field CRON parsing, invalid expressions rejected, DST spring-forward/fall-back, `SkipMissed` vs. `FireOnceIfMissed`, fresh `MessageId` per firing, gRPC ACL deny/allow, `Grpc` vs `Manual` origin isolation (`403`/`409`/`FailedPrecondition`), redaction-safe partial `PUT`, `ITestHarness` advancing `FakeTimeProvider`. |
| **Integration (SQL Server)** | Schema v3 → v4 upgrade, atomic fire-and-rearm commits dispatch + metadata update together, pause/resume stops/resumes firings, manual `TriggerRecurringNowAsync`, manual create/edit preserving `IsPaused` & redacted payload while protecting against gRPC overwrites, 8 concurrent replicas upserting same `ScheduleKey` produce exactly 1 row & 1 fire per tick, zero leaked dialogs. |
| **Live Browser E2E** | Headed Chrome DevTools MCP verifies `Recurring Schedules` panel rendering, `gRPC`/`Manual` badges, absence of `Edit` on `gRPC` rows, Create modal + `409` duplicate error + Edit modal (preserving redacted payload), strict CSP (`0` console errors), payload redaction, RBAC button gating (`Viewer` vs `Operator` vs `ReadOnlyMode`), and live `Pause`/`Resume`/`Trigger Now`/`Delete` across both origins. |
