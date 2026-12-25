# Feature 08 Specification & Execution Plan: Selective DLQ Replay/Purge & Custom Error Routing

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/08-selective-dlq-and-error-routing.md`](../08-selective-dlq-and-error-routing.md)
- **Feature #06 Alignment Baseline:** [`docs/fullfeature/6/README.md`](../6/README.md) (RBAC policies, `ReadOnlyMode`, `EnablePayloadInspection`, CSRF filter, audit logging, and strict script-hash CSP)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` remains enabled across all 5 packable packages.
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #08 requires **zero** SQL Server version drops (SQL Server 2019 / 2022 / 2025 / Azure SQL MI all remain supported), **zero** SQL schema changes (`TopologyModel.CurrentSchemaVersion` remains `2`), **zero** new tables/contracts/queues, and **zero** DDL or least-privilege grant changes (`TopologyScriptGenerator` already grants `SELECT` + `RECEIVE` on DLQ queues, `SEND` on all services, and `VIEW DEFINITION` on all services to `sb_service_runtime`).
- **Wire Protocol:** Zero changes to [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto).
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `<EnablePackageValidation>true</EnablePackageValidation>`).

---

## 1. Goal & Scope

Add selective, bounded, transactionally safe dead-letter queue operations (filterable Peek, selective Replay with optional `TargetEndpoint` override and `sb-dlq-replay-count` tracking, selective Purge including corrupt/unparseable entries via `QueueEntryKeys`) and declarative custom error routing (`DeadLetterEndpoint`) across `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Service`, and the embedded Monitoring WebUI — with zero SQL schema changes, zero poison-handling disablement risk on repeated zero-match scans, and full preservation of Feature #06 RBAC, CSRF, `ReadOnlyMode`, audit logging, and strict script-hash CSP.

### In Scope
- **`ServiceBroker.Net.Abstractions` (`Protocol` & `Management`):**
  - `ServiceBrokerHeaders.DeadLetterReplayCount = "sb-dlq-replay-count"`.
  - New `DeadLetterQueueEntryKey(Guid ConversationHandle, long MessageSequenceNumber)` for targeting individual corrupt/unparseable DLQ rows that have no `MessageId`.
  - Additive optional properties on `DeadLetterPeekResponse`, `DeadLetterReplayRequest`, `DeadLetterReplayResponse`, `DeadLetterPurgeRequest`, `DeadLetterPurgeResponse`, and `EndpointDiagnosticsDto`.
- **`ServiceBroker.Net.Service` (`Configuration`, `Topology`, `Persistence`, `Broker`, `Management`, `WebUi`):**
  - **Custom Error Routing (`DeadLetterEndpoint`):**
    - Declarative `DeadLetterEndpoint` on both [`EndpointTopologyDefinition`](../../../src/ServiceBroker.Net.Service/Configuration/EndpointTopologyDefinition.cs) (`SqlServerTransportOptions.Endpoints`) and [`EndpointRoutingOptions`](../../../src/ServiceBroker.Net.Service/Configuration/EndpointRoutingOptions.cs) (`SqlServerTransportOptions.EndpointRoutes`), supporting both pre-configured and dynamically registered (`RegisterEndpoint`) client endpoints.
    - Shared `DeadLetterRoutingValidator` in `ServiceBroker.Net.Service.Configuration` enforcing identifier allowlists, conflict detection (`Endpoints` vs `EndpointRoutes`), target existence in configured `Endpoints`, self-loop rejection (`A -> A`), and 3-color DFS multi-hop cycle rejection (`A -> B -> A`, `A -> B -> C -> B`).
    - [`DeadLetterRouter`](../../../src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs) routes terminal dead-letters (`SendToDeadLetterAsync`) to the custom endpoint's paired native DLQ service (`//servicebroker.net/services/{deadLetterEndpoint}/dlq`) using `DlqContractUri`/`DlqMessageTypeUri`, preserving `DeadLetterEnvelope.OriginalEndpoint` and `OriginalService`, while `RequeueRawDeadLetterAsync` always requeues verbatim to the currently scanned DLQ queue.
    - Emit `ServiceBrokerLogEventIds.MessageDeadLetteredToCustomEndpoint = 3003` when redirected.
    - Surface `DeadLetterEndpoint` in [`EndpointTopologyModel`](../../../src/ServiceBroker.Net.Service/Topology/EndpointTopologyModel.cs), [`EndpointDiagnosticsDto`](../../../src/ServiceBroker.Net.Abstractions/Management/EndpointDiagnosticsDto.cs), `PipelineDiagnosticsService`, `TopologyManagementService`, and WebUI Endpoints table / SVG topology diagram.
  - **Selective DLQ Peek, Replay & Purge:**
    - `ManagementOptions.MaxDeadLetterScanCount` (default `5_000`) and `ManagementOptions.MaxDeadLetterScanBytes` (default `64 MiB`), validated in `ManagementOptionsValidator`.
    - Pure, deterministic `DeadLetterEntryFilter` supporting logical `AND` across `MessageType`, `Reason`, `OlderThanUtc`, `NewerThanUtc`, `OriginalEndpoint`, plus explicit row selection (`MessageIds` and, on Purge, `QueueEntryKeys` unioned with `MessageIds`).
    - Streaming, byte-bounded `IDeadLetterQueueStore.PeekAsync` + `ServiceExistsAsync` in [`SqlDeadLetterQueueStore`](../../../src/ServiceBroker.Net.Service/Persistence/SqlDeadLetterQueueStore.cs).
    - Non-destructive pre-flight `PeekAsync(maxMatches: 1)` zero-match short-circuit (preventing both sequence-number churn **and** SQL Server `POISON_MESSAGE_HANDLING` queue disablement on repeated zero-match calls) combined with single-transaction selective `RECEIVE` (`SelectiveReceiveBatchSize = 64`), replay/purge, verbatim FIFO re-enqueue of non-matching entries via `RequeueRawDeadLetterAsync`, and explicit `RollbackAsync` race guard inside the transaction.
    - Replay target precedence (`request.TargetEndpoint` > `dlqEnvelope.OriginalEndpoint` > DLQ's own endpoint), validating explicit `TargetEndpoint` against topology/`sys.services`, and incrementing `sb-dlq-replay-count` header on each replay.
    - Query filter parameters on `GET /api/v1/endpoints/{name}/dlq` (`messageType`, `reason`, `olderThanUtc`, `newerThanUtc`, `originalEndpoint`) and enriched sanitized audit targets in `ManagementAuditEndpointFilter` (`EventId 6106`, zero payloads/secrets).
  - **WebUI ([`monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html)):**
    - Endpoints table & SVG topology diagram badges for custom `DeadLetterEndpoint`.
    - DLQ filter bar (`MessageType`, `Reason`, `OriginalEndpoint`, `NewerThan (UTC)`, `OlderThan (UTC)`), per-row selection checkboxes, Select All Visible, **Replay Selected** (with optional `TargetEndpoint` input), **Purge Selected** (with confirmation, supporting corrupt rows via `queueEntryKeys`), `ScannedCount`/`SkippedCount` banners, `originalEndpoint` provenance column/badge, full RBAC + `ReadOnlyMode` gating, and zero inline event handlers (preserving strict SHA-256 script-hash CSP).
- **Documentation, Tests & Verification:**
  - Updated root `README.md`, `src/ServiceBroker.Net.Abstractions/README.md`, `docs/spec/08-reliability.md`, `docs/spec/adr/ADR-012.md`, `docs/operations-runbook.md`, and roadmap status docs.
  - Unit tests, Kestrel E2E tests, real SQL Server Testcontainers integration tests, **Live Browser E2E Verification via Chrome DevTools MCP** (headed/visible Chrome, zero Playwright), 5-package `.nupkg` audit, and parallel dual read-only review sign-off.

### Out of Scope
- Changes to `ServiceBroker.Net.Client`, `ServiceBroker.Net.Testing`, `ServiceBroker.Net.Outbox.Abstractions`, `ServiceBroker.Net.EntityFrameworkCore`, `ServiceBroker.Net.TestBench`, or `protos/servicebroker/v1/broker.proto`.
- Cross-database/cross-instance DLQ forwarding (`RemoteBrokerInstanceGuid` for DLQ) or automatic consumer processing of DLQ queues.
- Mutating `MessageEnvelope.ExpiresAt` on replay (preserve original TTL semantics).
- New SQL metadata tables or polling indexes (remains 100% native Service Broker queues).

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (Additive `Abstractions` Contracts):** `ServiceBrokerHeaders.DeadLetterReplayCount` (`"sb-dlq-replay-count"`), `DeadLetterQueueEntryKey`, and optional filter/scan/routing fields on `DeadLetterPeekResponse`, `DeadLetterReplayRequest`, `DeadLetterReplayResponse`, `DeadLetterPurgeRequest`, `DeadLetterPurgeResponse`, and `EndpointDiagnosticsDto` compile cleanly with full XML docs and pass `<EnablePackageValidation>true</EnablePackageValidation>`.
2. **AC-2 (`ManagementOptions` Scan Bounds & Validation):** `ManagementOptions.MaxDeadLetterScanCount` (default `5_000`) and `MaxDeadLetterScanBytes` (default `64 MiB`) are validated `>= 1` at startup in `ManagementOptionsValidator`.
3. **AC-3 (Custom `DeadLetterEndpoint` Validation & Cycle Rejection):** `SqlServerTransportOptionsValidator` and `TopologyModel.Build` validate `DeadLetterEndpoint` across both `Endpoints` and `EndpointRoutes`: rejecting invalid endpoint slugs, conflicting values between `Endpoints` and `EndpointRoutes`, targets missing from `Endpoints`, self-loops (`A -> A`), and multi-hop cycles (`A -> B -> A`, `A -> B -> C -> B`), while permitting valid non-cyclic chains (`A -> B -> C`) and dynamically registered source endpoints configured in `EndpointRoutes`.
4. **AC-4 (Custom `DeadLetterEndpoint` Runtime Delivery & Replay):** Terminal dead-letters from `orders` (with `DeadLetterEndpoint = "shared-errors"`) are delivered to `[sb].[q_shared_errors_dlq]` (`//prefix/services/shared-errors/dlq`) with `DeadLetterEnvelope.OriginalEndpoint == "orders"`; `EndpointDiagnosticsDto.DeadLetterEndpoint` exposes `"shared-errors"`; replaying from `shared-errors` with `TargetEndpoint = null` routes each message back to its own `OriginalEndpoint` (`orders`). Works identically under `AutoCreate`, `ValidateOnly`, and `TopologyScriptGenerator` with zero schema changes.
5. **AC-5 (Pure Filter Matcher — AND Semantics & Corrupt Entries):** `DeadLetterEntryFilter` evaluates logical `AND` across `MessageType` (primary + polymorphic `MessageTypes`, case-insensitive), `Reason`, `OlderThanUtc` (`<=`), `NewerThanUtc` (`>=`), `OriginalEndpoint` (case-insensitive), and explicit selections (`MessageIds`, plus `QueueEntryKeys` unioned on Purge). Rejects `NewerThanUtc > OlderThanUtc`, undefined `DeadLetterReason`, invalid `OriginalEndpoint`, and invalid `Guid.Empty` / negative sequence numbers with `400 Bad Request`.
6. **AC-6 (Filtered Streaming Peek):** `GET /api/v1/endpoints/{name}/dlq` accepts optional query params `maxCount`, `messageType`, `reason`, `olderThanUtc`, `newerThanUtc`, `originalEndpoint`; scans up to `MaxDeadLetterScanCount` / `MaxDeadLetterScanBytes`; returns matching entries + accurate `ScannedCount` & `HasMore`; enforces Feature #06 payload-inspection RBAC and default redaction.
7. **AC-7 (Atomic Selective Replay & Header Increment):** `POST /api/v1/endpoints/{name}/dlq/replay` atomically replays only matching valid entries inside a single SQL transaction, preserves non-matching and corrupt entries verbatim in original FIFO order on the DLQ, increments `sb-dlq-replay-count` (`1`, `2`, ...) while stripping fault headers and resetting `sb-redelivery-count = "0"`, and returns accurate `ReplayedCount`, `SkippedUnparseableCount`, `ScannedCount`, `SkippedCount`, and `TargetEndpoint`.
8. **AC-8 (`TargetEndpoint` Override & Validation):** Specifying `TargetEndpoint` on Replay validates the slug and verifies existence in topology or SQL `sys.services` (returning `400 Bad Request` for nonexistent endpoints) before routing all matched messages to `TargetEndpoint` while preserving `sb-original-endpoint`.
9. **AC-9 (Atomic Selective Purge & Corrupt Row Purge):** `DELETE /api/v1/endpoints/{name}/dlq` requires `Confirm = true`, preserves unfiltered FIFO fast path, and when filters (`MessageIds`, `QueueEntryKeys`, `MessageType`, `Reason`, `OlderThanUtc`, `NewerThanUtc`, `OriginalEndpoint`) are active, atomically removes only matching entries (including corrupt entries matched by `Reason = DeserializationFailed` or `QueueEntryKeys`) while preserving non-matching entries verbatim in original FIFO order.
10. **AC-10 (Zero-Match No-Churn & SQL Poison-Handling Safety):** When zero entries match Replay or Purge (including Replay on an all-corrupt DLQ), pre-flight non-destructive scan short-circuits without executing `RECEIVE` (and concurrent-race zero-match rolls back inside tx), leaving original `conversation_handle` and `message_sequence_number` untouched and keeping `[sb].[q_{endpoint}_dlq]` `is_receive_enabled = 1` even after 6+ consecutive zero-match calls.
11. **AC-11 (RBAC, `ReadOnlyMode`, CSRF & Audit Logging):** Filtered Peek requires `Viewer` (+ `PayloadReader`/`Admin` for unredacted payloads); Selective Replay and Purge require `Operator` (blocked with `403` in `ReadOnlyMode`), enforce Cookie CSRF protection, and emit `EventId 6106` with sanitized target metadata (including `TargetEndpoint` and `[filtered]`, zero payloads/secrets).
12. **AC-12 (WebUI DLQ Controls & Strict CSP):** `monitoring.html` renders the DLQ filter bar, per-row checkboxes, Select All, Replay Selected + TargetEndpoint input, Purge Selected (handling corrupt rows via `queueEntryKeys`), `ScannedCount`/`SkippedCount` status banners, and custom `DeadLetterEndpoint` badges; hides/disables controls per `/api/v1/auth/me` and `ReadOnlyMode`; contains zero inline `onclick`/`onchange` handlers and passes strict SHA-256 script-hash CSP.
13. **AC-13 (Architecture Guards):** `ArchitectureGuardTests` passes unchanged (zero DAG cycles, `Configuration -> Infrastructure` preserved, `Broker` free of ASP.NET Core/gRPC, `WebUi` isolated, `SqlClient` restricted to `Infrastructure`/`Persistence`, zero `WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`).
14. **AC-14 (Documentation Completeness):** Root `README.md`, `Abstractions/README.md`, `docs/spec/08-reliability.md`, `docs/spec/adr/ADR-012.md`, and `docs/operations-runbook.md` document selective DLQ operations, scan bounds, `sb-dlq-replay-count`, and custom `DeadLetterEndpoint` routing with pure LF line endings and zero broken links.
15. **AC-15 (Real SQL Server Integration Verification):** `SelectiveDlqAndErrorRoutingSqlIntegrationTests` passes against real SQL Server Testcontainers covering mixed-DLQ selective replay, repeated replay `sb-dlq-replay-count` increment, `TargetEndpoint` override + invalid target rejection, selective purge (by ID, type, reason, timestamp, and corrupt `QueueEntryKeys`), 6 consecutive zero-match calls with sequence-number invariance and `is_receive_enabled = 1`, and custom `DeadLetterEndpoint` delivery + replay back to `OriginalEndpoint` + `ValidateOnly`/`TopologyScriptGenerator` parity.
16. **AC-16 (Release Packaging, Live Browser E2E & Dual Review):** Release build + all 5 `.nupkg` packages pass validation; **Live Browser E2E Verification via Chrome DevTools MCP** passes with `0` console errors and `0` CSP violations; parallel `dotnet-reviewer` & `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major).

---

## 3. Architectural Decisions & Trade-Offs

### D1. Custom `DeadLetterEndpoint` Routes to the Target's Paired Native DLQ Service (`//prefix/services/{target}/dlq`)
- **Decision:** When endpoint `orders` configures `DeadLetterEndpoint = "shared-errors"`, `DeadLetterRouter.SendToDeadLetterAsync` sends the canonical `DeadLetterEnvelope` (with `OriginalEndpoint = "orders"` and `OriginalService = "//servicebroker.net/services/orders"`) onto `shared-errors`'s **paired native DLQ service** (`//servicebroker.net/services/shared-errors/dlq`, `DlqContractUri`, `DlqMessageTypeUri`) — **not** onto `shared-errors`'s primary queue.
- **Why:**
  1. `shared-errors`'s primary queue (`q_shared_errors`) is bound to `MessagingContractUri` (`MessageEnvelope`), whereas `q_shared_errors_dlq` is bound to `DlqContractUri` (`DeadLetterEnvelope`).
  2. `GET /api/v1/endpoints/shared-errors/dlq`, selective replay, selective purge, payload redaction, and the WebUI DLQ tab immediately work out of the box with zero schema or DDL changes.
  3. Replaying messages from `shared-errors`'s DLQ with `TargetEndpoint = null` automatically routes each message back to its own `DeadLetterEnvelope.OriginalEndpoint` (e.g., `"orders"` or `"billing"`), while explicit `TargetEndpoint` overrides destination for all matched messages.
  4. `DeadLetterRouter.RequeueRawDeadLetterAsync` **always** targets `endpoint.DeadLetterServiceUri` (the queue currently being scanned) and never follows `DeadLetterEndpoint`, preventing accidental re-forwarding during selective replay/purge on a multi-hop non-cyclic chain (`A -> B -> C`).
  5. `ServiceBrokerMetrics.RecordMessageDeadLettered(endpoint.EndpointName, reason)` keeps attributing faults to the originating endpoint (`orders`), while structured logging emits `EventId 3003` (`MessageDeadLetteredToCustomEndpoint`) when redirected (and `EventId 3001` otherwise).

### D2. Dual Configuration Placement (`EndpointTopologyDefinition` + `EndpointRoutingOptions`) & Startup/Runtime Validation
- **Decision:** Add optional `string? DeadLetterEndpoint = null` on **both** `EndpointTopologyDefinition` and `EndpointRoutingOptions`.
- **Merge & Conflict Rules:**
  - `SqlServerTransportOptions.ToTopologyOptions(...)` merges `EndpointRoutes[name].DeadLetterEndpoint` when an `EndpointTopologyDefinition` leaves `DeadLetterEndpoint == null`.
  - If both `Endpoints` and `EndpointRoutes` specify non-null `DeadLetterEndpoint` values for the same endpoint and they differ (case-insensitively), startup validation fails fast with `ValidateOptionsResult.Fail(...)`.
  - **Target Existence:** Every configured `DeadLetterEndpoint` MUST be a valid endpoint slug (`SqlIdentifierValidator.ValidateEndpointName`) AND MUST exist in `options.Endpoints` (case-insensitive) so `AutoCreate`, `ValidateOnly`, and `TopologyScriptGenerator` always provision/validate `[sb].[q_{target}_dlq]` and `//prefix/services/{target}/dlq`.
  - **Dynamic Client Endpoints (`RegisterEndpointAsync`):** Source endpoints configured only in `EndpointRoutes` (not pre-listed in `Endpoints`) are allowed at startup as long as their `DeadLetterEndpoint` target exists in `Endpoints`. When the client dynamically calls `RegisterEndpoint("dynamic-orders")`, `BrokerEngine.RegisterEndpointAsync` attaches the configured `DeadLetterEndpoint` from `EndpointRoutingResolver` into the `EndpointTopologyDefinition`.
  - **Cycle Detection (3-Color DFS):** Reject self-loops (`A -> A`) and any multi-hop cycle (`A -> B -> A`, `A -> B -> C -> B`) across the union of `Endpoints` and `EndpointRoutes` (normalizing full service URI keys in `EndpointRoutes` via slug extraction).
  - **Namespace DAG Compliance:** Place `DeadLetterRoutingValidator` in `ServiceBroker.Net.Service.Configuration` (depends only on `Infrastructure`), so both `SqlServerTransportOptionsValidator` (`Configuration`) and `TopologyModel.Build` (`Topology`) share one DRY validator with **zero** changes to `ArchitectureGuardTests`'s acyclic `Service` namespace DAG.

### D3. Selective Filter Semantics, Parameter Names & Corrupt Entry Handling
- **Canonical Filter Parameters (AND semantics across all specified criteria):**
  - `MessageIds` (`IReadOnlyList<Guid>?`, Replay & Purge) — rejects `Guid.Empty` with `400 Bad Request`.
  - `QueueEntryKeys` (`IReadOnlyList<DeadLetterQueueEntryKey>?`, Purge only) — rejects `ConversationHandle == Guid.Empty` or `MessageSequenceNumber < 0` with `400 Bad Request`. When both `MessageIds` and `QueueEntryKeys` are non-empty on Purge, they combine with **OR** as the "explicit selection" predicate, which is then **AND**-ed with all other filters. This lets operators select and purge both valid rows and corrupt (`MessageId == null`) rows in a single WebUI "Purge Selected" action.
  - `MessageType` (`string?`, Peek/Replay/Purge) — trimmed, case-insensitive exact URN match against `OriginalEnvelope.MessageType` or any entry in `OriginalEnvelope.MessageTypes` (polymorphic event URNs). Corrupt entries (`OriginalEnvelope == null`) never match a `MessageType` filter.
  - `Reason` (`DeadLetterReason?`, Peek/Replay/Purge) — `[property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))]` on request DTOs; validated via `Enum.IsDefined` (`400 Bad Request` on out-of-range integer). Raw non-JSON corrupt entries match `Reason == DeadLetterReason.DeserializationFailed`.
  - `OlderThanUtc` (`DateTimeOffset?`, Peek/Replay/Purge) — inclusive upper bound (`DeadLetteredAt <= OlderThanUtc`).
  - `NewerThanUtc` (`DateTimeOffset?`, Peek/Replay/Purge) — inclusive lower bound (`DeadLetteredAt >= NewerThanUtc`). Validated: `NewerThanUtc <= OlderThanUtc` (`400 Bad Request` otherwise). Raw non-JSON entries (lacking a canonical `DeadLetteredAt`) do not match timestamp filters; canonical `DeserializationFailed` envelopes DO have a real `DeadLetteredAt` and evaluate normally.
  - `OriginalEndpoint` (`string?`, Peek/Replay/Purge) — trimmed, validated via `SqlIdentifierValidator.ValidateEndpointName`, matched case-insensitively against `DeadLetterEnvelope.OriginalEndpoint` (fallback: the DLQ's own endpoint for raw non-JSON entries).
  - `TargetEndpoint` (`string?`, Replay only) — trimmed, validated via `SqlIdentifierValidator.ValidateEndpointName`, and verified to exist in `model.Endpoints` OR SQL `sys.services` via `IDeadLetterQueueStore.ServiceExistsAsync` (`400 Bad Request` if missing, preventing silent `sys.transmission_queue` blackholing on typos).
- **Replay Target Resolution Precedence:**
  1. Explicit `request.TargetEndpoint` (if non-whitespace) -> all matched entries go to `TargetEndpoint`.
  2. Else `dlqEnvelope.OriginalEndpoint` (if non-whitespace & valid slug) -> each matched entry returns to its originating endpoint (critical for shared `DeadLetterEndpoint` queues).
  3. Else fallback to the DLQ's own `validEndpoint`.
- **Replay Header Mutation (`PrepareReplayedEnvelope`):**
  - Strip all 6 `FaultHeadersToStripOnReplay` (`sb-fault-exception-type`, `sb-fault-message`, `sb-fault-stacktrace`, `sb-fault-timestamp`, `sb-fault-host`, `sb-retry-count`).
  - Preserve `sb-original-message-id` (populate from `original.MessageId` if missing) and `sb-original-endpoint` (populate from `dlqEnvelope.OriginalEndpoint` if missing).
  - Reset `sb-redelivery-count = "0"`.
  - Set `sb-replayed-at` to UTC ISO-8601 (`"O"`).
  - Increment `sb-dlq-replay-count` (`ServiceBrokerHeaders.DeadLetterReplayCount`): `"1"` on first replay, `"2"` on second replay, etc. (clamped safely at `int.MaxValue`).

### D4. Bounded Memory, Safe Zero-Match Short-Circuit (SQL Poison Handling Protection) & Service Broker `RECEIVE` Invariant
- **Critical SQL Server Guardrail:**
  - Every native DLQ queue (`[sb].[q_{endpoint}_dlq]`) is provisioned with `POISON_MESSAGE_HANDLING (STATUS = ON)`.
  - In SQL Server Service Broker, **5 consecutive outer `ROLLBACK TRANSACTION`s after `RECEIVE`** on a queue automatically sets `is_receive_enabled = 0` (disabling the queue and flipping `/health/ready` to `503 Unhealthy`).
  - **Solution:** For Replay and filtered Purge, execute a **non-destructive read-only pre-flight scan** via `IDeadLetterQueueStore.PeekAsync(maxMatches: 1, maxScanCount, maxScanBytes, predicate)` BEFORE opening a `RECEIVE` write transaction:
    - **If 0 matches exist** (or only unparseable entries on Replay): immediately return `0` replayed/purged with exact `ScannedCount`, `SkippedCount`, and `SkippedUnparseableCount` — **zero `RECEIVE` executed**, **zero sequence-number churn**, **zero write locks**, and **zero risk of SQL Server disabling the DLQ even after 100 consecutive zero-match requests**.
    - **If >= 1 match exists:** `PeekAsync(maxMatches: 1)` stops at the very first matching row (minimal I/O) and proceeds into the single ACID SQL `RECEIVE` transaction.
    - **Concurrent race guard inside the `RECEIVE` transaction:** If another operator concurrently purged the matching row between pre-flight and `RECEIVE` so `matched == 0` inside the write transaction, explicitly execute `await txContext.RollbackAsync(cancellationToken)` so the DLQ remains completely untouched with zero sequence churn.
- **SQL Service Broker `RECEIVE` Loop Invariant:**
  - `RECEIVE TOP (@BatchSize)` returns messages from **at most one `conversation_group_id`** per call.
  - Therefore, selective Replay and selective Purge loops use `SelectiveReceiveBatchSize = 64` (reducing SQL round-trips up to 64x vs `batchSize: 1`) and MUST terminate only on `batch.Count == 0`, `matchedCount == clampedMax`, `scanned >= maxScan`, byte-budget exceeded, or (when filtering solely by `QueueEntryKeys`) all unique keys found — **never** on `batch.Count < take`.
  - Any leftover messages pulled in the final batch after hitting `clampedMax` are appended verbatim to `preservedRawBodies` in original order and re-enqueued atomically on the same transaction.
  - Service Broker `EndDialog`/`Error` system messages handled by `ServiceBrokerSystemMessageHandler` are **not** counted in `ScannedCount`/`SkippedCount`/`ReplayedCount`/`PurgedCount`.
- **Memory Bounds:**
  - `ManagementOptions.MaxDeadLetterScanCount` (default `5_000`) caps rows scanned per Peek/Replay/Purge.
  - `ManagementOptions.MaxDeadLetterScanBytes` (default `64 MiB`) caps cumulative scanned/buffered payload bytes (always permitting at least 1 message so a single large valid message still processes).
  - In `SqlDeadLetterQueueStore.PeekAsync`, non-matching entries are filtered during `SqlDataReader` streaming and immediately discarded for GC — only up to `maxMatches` matched rows are buffered.
- **Count Invariants:**
  - `DeadLetterReplayResponse`: `ReplayedCount + SkippedCount == ScannedCount` and `SkippedCount >= SkippedUnparseableCount`.
  - `DeadLetterPurgeResponse`: `PurgedCount + SkippedCount == ScannedCount`.

### D5. Audit Logging & Strict Script-Hash CSP WebUI
- `ManagementAuditEndpointFilter` enriches `EventId 6106` `target` for selective DLQ mutations without ever logging payloads or secrets:
  - Replay: `endpoint:{name}`, `endpoint:{name}[filtered]`, `endpoint:{name}->target:{targetEndpoint}`, or `endpoint:{name}->target:{targetEndpoint}[filtered]`.
  - Purge: `endpoint:{name}` or `endpoint:{name}[filtered]`.
- `WebUi/monitoring.html` uses strictly `addEventListener` / delegated `click` & `change` handlers inside the single `<script>` block (zero inline `onclick`/`onchange`), so `MonitoringWebUiEndpoints` computes a valid SHA-256 `script-src` hash with zero `'unsafe-inline'`.

---

## 4. Configuration Schema Example

```json
{
  "ServiceBroker": {
    "Transport": {
      "Endpoints": [
        {
          "EndpointName": "orders",
          "EnableNativePoisonMessageHandling": true,
          "DeadLetterEndpoint": "shared-errors"
        },
        {
          "EndpointName": "shared-errors",
          "EnableNativePoisonMessageHandling": true
        }
      ],
      "EndpointRoutes": {
        "dynamic-orders": {
          "DeadLetterEndpoint": "shared-errors"
        }
      }
    },
    "Management": {
      "MaxDeadLetterScanCount": 5000,
      "MaxDeadLetterScanBytes": 67108864
    }
  }
}
```

---

## 5. Public Contracts, DI Lifetimes, Event IDs & Namespace DAG

### `ServiceBroker.Net.Abstractions` Public Contracts
```csharp
// src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs
public const string DeadLetterReplayCount = "sb-dlq-replay-count";

// src/ServiceBroker.Net.Abstractions/Management/DeadLetterQueueEntryKey.cs (new)
public sealed record DeadLetterQueueEntryKey(
    Guid ConversationHandle,
    long MessageSequenceNumber);

// src/ServiceBroker.Net.Abstractions/Management/DeadLetterPeekResponse.cs
public sealed record DeadLetterPeekResponse(
    string EndpointName,
    bool PayloadInspectionEnabled,
    int Count,
    IReadOnlyList<DeadLetterSummaryDto> Messages,
    int ScannedCount = 0,
    bool HasMore = false);

// src/ServiceBroker.Net.Abstractions/Management/DeadLetterReplayRequest.cs
public sealed record DeadLetterReplayRequest(
    int MaxCount = 50,
    IReadOnlyList<Guid>? MessageIds = null,
    string? MessageType = null,
    [property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason? Reason = null,
    DateTimeOffset? OlderThanUtc = null,
    DateTimeOffset? NewerThanUtc = null,
    string? TargetEndpoint = null,
    string? OriginalEndpoint = null);

// src/ServiceBroker.Net.Abstractions/Management/DeadLetterReplayResponse.cs
public sealed record DeadLetterReplayResponse(
    string EndpointName,
    int ReplayedCount,
    int SkippedUnparseableCount,
    IReadOnlyList<Guid> ReplayedMessageIds,
    int ScannedCount = 0,
    int SkippedCount = 0,
    string? TargetEndpoint = null);

// src/ServiceBroker.Net.Abstractions/Management/DeadLetterPurgeRequest.cs
public sealed record DeadLetterPurgeRequest(
    bool Confirm = false,
    int MaxCount = 100,
    IReadOnlyList<Guid>? MessageIds = null,
    string? MessageType = null,
    [property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason? Reason = null,
    DateTimeOffset? OlderThanUtc = null,
    DateTimeOffset? NewerThanUtc = null,
    string? OriginalEndpoint = null,
    IReadOnlyList<DeadLetterQueueEntryKey>? QueueEntryKeys = null);

// src/ServiceBroker.Net.Abstractions/Management/DeadLetterPurgeResponse.cs
public sealed record DeadLetterPurgeResponse(
    string EndpointName,
    int PurgedCount,
    int ScannedCount = 0,
    int SkippedCount = 0);

// src/ServiceBroker.Net.Abstractions/Management/EndpointDiagnosticsDto.cs
public sealed record EndpointDiagnosticsDto(
    string EndpointName,
    string QueueName,
    string ServiceUri,
    string DeadLetterQueueName,
    string DeadLetterServiceUri,
    bool IsReceiveEnabled,
    bool IsFlaggedDisabled,
    long QueueDepth,
    long DeadLetterDepth,
    long ReceiveBatchCount,
    string? DeadLetterEndpoint = null);
```

### `ServiceBroker.Net.Service` Public Contracts
- `EndpointTopologyDefinition(string EndpointName, bool EnableNativePoisonMessageHandling = true, string? DeadLetterEndpoint = null)`
- `EndpointRoutingOptions.DeadLetterEndpoint` (`string?`)
- `ManagementOptions.MaxDeadLetterScanCount` (`int`, default `5_000`) & `ManagementOptions.MaxDeadLetterScanBytes` (`long`, default `64 * 1024 * 1024`)
- `EndpointTopologyModel(..., string? DeadLetterEndpoint = null)`
- `DeadLetterPeekQuery` (`ServiceBroker.Net.Service.Management`): `public sealed record DeadLetterPeekQuery(string? MessageType = null, DeadLetterReason? Reason = null, DateTimeOffset? OlderThanUtc = null, DateTimeOffset? NewerThanUtc = null, string? OriginalEndpoint = null)`
- `DeadLetterPeekBatch` (`ServiceBroker.Net.Service.Persistence`): `public sealed record DeadLetterPeekBatch(IReadOnlyList<DeadLetterQueueEntry> Entries, int ScannedCount, bool HasMore)`
- `IDeadLetterQueueStore`:
  - `Task<DeadLetterPeekBatch> PeekAsync(string schemaName, string deadLetterQueueName, string deadLetterMessageTypeUri, int maxMatches, int maxScanCount, long maxScanBytes, Func<DeadLetterQueueEntry, bool>? predicate = null, CancellationToken cancellationToken = default)`
  - `Task<bool> ServiceExistsAsync(IBrokerTransactionContext transaction, string serviceUri, CancellationToken cancellationToken = default)`
- Optional constructor parameter `EndpointRoutingResolver? routingResolver = null` on `DeadLetterRouter`, `BrokerEngine`, and `PipelineDiagnosticsService`.

### DI Lifetimes, Event IDs & Namespace DAG
- **DI Lifetimes:** Zero new DI registrations required (`DeadLetterRouter`, `BrokerEngine`, `PipelineDiagnosticsService`, `DeadLetterManagementService`, `SqlDeadLetterQueueStore`, and `EndpointRoutingResolver` are already `Singleton`s).
- **New `ServiceBrokerLogEventIds` Constant:**
  - `MessageDeadLetteredToCustomEndpoint = 3003` (`LogLevel.Error`, logs `MessageId`, originating `EndpointName`, `DeadLetterEndpoint`, `Reason`, `ExceptionType`).
- **Namespace DAG:** Zero changes to `ArchitectureGuardTests`'s acyclic `Service` namespace DAG (`DeadLetterRoutingValidator` resides in `Configuration` -> depends only on `Infrastructure`).

---

## 6. Execution Rules, 6-Wave Plan & Risk Matrix

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–5 execute sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (plus markdown/LF checks in Wave 4 and SQL integration tests in Wave 5).
3. **Final Gate, Live Browser E2E & Parallel Dual Review (Wave 6):** Release build + all-5 `.nupkg` validation audit, Release unit + SQL integration tests, **Live Browser E2E Verification via Chrome DevTools MCP** (headed/visible Chrome, zero Playwright), parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure.
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-abstractions-options-filter-and-routing-validation.md`](./wave-1-abstractions-options-filter-and-routing-validation.md) | `dotnet-implementer` (sequential) | `DeadLetterReplayCount` header, `DeadLetterQueueEntryKey`, additive DTOs, `MaxDeadLetterScanCount`/`MaxDeadLetterScanBytes`, `DeadLetterEndpoint` options & `DeadLetterRoutingValidator`, `DeadLetterPeekQuery`, `DeadLetterEntryFilter`, Wave 1 unit tests. | Format + Build + Pack (`Abstractions`) + Unit |
| **Wave 2** | [`wave-2-selective-dlq-store-router-and-management-service.md`](./wave-2-selective-dlq-store-router-and-management-service.md) | `dotnet-implementer` (sequential) | `EventId 3003`, `DeadLetterPeekBatch`, streaming bounded `SqlDeadLetterQueueStore` + `ServiceExistsAsync`, `DeadLetterRouter` custom DLQ routing, `BrokerEngine` dynamic endpoint attach, `TopologyManagementService` & `PipelineDiagnosticsService`, selective `DeadLetterManagementService` with pre-flight short-circuit, Wave 2 unit tests. | Format + Build + Unit |
| **Wave 3** | [`wave-3-management-api-audit-and-webui-dlq-controls.md`](./wave-3-management-api-audit-and-webui-dlq-controls.md) | `dotnet-implementer` (sequential) | `GET .../dlq` query filters, enriched sanitized audit targets (`EventId 6106`), `monitoring.html` DLQ filter bar, row checkboxes, Replay/Purge Selected, custom `DeadLetterEndpoint` badges, RBAC/`ReadOnlyMode` gating, zero inline handlers, Wave 3 unit/Kestrel tests. | Format + Build + Unit |
| **Wave 4** | [`wave-4-documentation-and-runbook-updates.md`](./wave-4-documentation-and-runbook-updates.md) | `dotnet-implementer` (sequential) | Update root `README.md`, `Abstractions/README.md`, `docs/spec/08-reliability.md`, `docs/spec/adr/ADR-012.md`, and `docs/operations-runbook.md` (pure LF). | LF/Link check + Format + Build |
| **Wave 5** | [`wave-5-sql-integration-tests-and-architecture-guards.md`](./wave-5-sql-integration-tests-and-architecture-guards.md) | `dotnet-implementer` (sequential) | Real SQL Server Testcontainers `SelectiveDlqAndErrorRoutingSqlIntegrationTests` (6 scenarios incl. 6x zero-match poison-handling safety & custom `DeadLetterEndpoint` round-trip) + `ArchitectureGuardTests`. | Format + Build + Unit + SQL Integration |
| **Wave 6** | [`wave-6-packaging-live-browser-e2e-and-dual-review.md`](./wave-6-packaging-live-browser-e2e-and-dual-review.md) | Gate + Chrome DevTools MCP + Dual Reviewers (read-only) | Release gate + all-5 `.nupkg` audit, **Live Browser E2E via Chrome DevTools MCP** (headed Chrome), parallel `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (max 3 fix rounds), status closure. | Full Release Gate + Browser E2E + Dual `PASS` |

### Key Risks & Mitigations
| Risk | Mitigation |
| :--- | :--- |
| Repeated zero-match `RECEIVE` + `ROLLBACK` tripping SQL Server `POISON_MESSAGE_HANDLING (STATUS = ON)` and disabling `[sb].[q_{ep}_dlq]` | Pre-flight non-destructive `PeekAsync(maxMatches: 1)` short-circuits zero-match calls before opening a `RECEIVE` tx; verified by 6-consecutive-call SQL integration test checking `is_receive_enabled == 1`. |
| OOM when scanning huge DLQs with large payloads | Enforce both `MaxDeadLetterScanCount` (default `5_000`) and `MaxDeadLetterScanBytes` (default `64 MiB`); stream & discard non-matching rows during `PeekAsync`. |
| Missing messages across multiple Service Broker conversation groups | `RECEIVE` loops strictly terminate on `batch.Count == 0` (never `batch.Count < take`). |
| Silent `sys.transmission_queue` blackholing on misspelled `TargetEndpoint` | Validate `TargetEndpoint` against `model.Endpoints` OR SQL `sys.services` (`ServiceExistsAsync`) before replaying (`400 Bad Request` on missing target). |
| Dead-letter routing loops (`A -> A`, `A -> B -> A`, `A -> B -> C -> B`) or unprovisioned target DLQ | Shared `DeadLetterRoutingValidator` enforces identifier allowlist, target existence in `Endpoints`, and 3-color DFS cycle detection at both startup (`ValidateOnStart`) and `TopologyModel.Build`. |
| CSP regression in `monitoring.html` | Zero inline `onclick`/`onchange` attributes; automated unit test + Live Chrome DevTools MCP check assert `0` CSP violations. |
