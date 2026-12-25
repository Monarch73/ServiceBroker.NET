# 08 — Selective DLQ Replay/Purge & Custom Error Routing [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented and verified (`docs/fullfeature/8/README.md`). |
| **Priority** | **#8** (`v2.2` Security & Core Parity) |
| **Estimated Adoption Multiplier** | **8 / 10** — Huge operational pain reliever in real production incidents: operators almost never want to blindly replay or purge an entire DLQ; they need to replay only `OrderSubmitted` messages or a specific `MessageId` / `DeadLetterReason`. |
| **Relative Effort** | `S–M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Service` (`Persistence`, `Management`, `WebUi`). |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (additive optional filter properties on existing request DTOs; existing FIFO `MaxCount` calls continue unchanged). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

Today:
- `DeadLetterReplayRequest` and `DeadLetterPurgeRequest` only accept FIFO `MaxCount`, so an operator facing 200 mixed poison + transient failures cannot replay only the transient ones without pulling everything off the DLQ.
- Dead-lettered messages always go to `[sb].[q_{endpoint}_dlq]`; there is no option to route errors to a shared/custom dead-letter endpoint (equivalent to RabbitMQ `x-dead-letter-exchange` / `x-dead-letter-routing-key`).

---

## 2. Architecture & SQL Service Broker Design

### 2.1 Safe Selective DLQ Operations Over Native FIFO Queues
SQL Server Service Broker queues (`[sb].[q_{endpoint}_dlq]`) are strict FIFO queues — you cannot `DELETE WHERE MessageId = @id` directly without `RECEIVE`ing.

Implement selective replay/purge **atomically inside a single SQL transaction** in [`SqlDeadLetterQueueStore`](../../src/ServiceBroker.Net.Service/Persistence/SqlDeadLetterQueueStore.cs):
1. `RECEIVE TOP (@scanLimit)` rows from `[sb].[q_{endpoint}_dlq]` into memory (bounded by `ManagementOptions.MaxDeadLetterScanCount`, e.g., `5000`, so memory stays strictly bounded).
2. Evaluate filters (`MessageIds`, `MessageType`, `Reason`, `OlderThanUtc`, `MinFailedAtUtc`).
3. **Matching rows:**
   - Replay → enqueue back onto the original endpoint queue (or optional `TargetEndpoint` override) on a pooled dialog, incrementing `sb-dlq-replay-count` header.
   - Purge → drop inside the transaction (conversation already ended or ended cleanly).
4. **Non-matching rows:** Re-enqueue back onto `[sb].[q_{endpoint}_dlq]` using the **same transaction** (preserving `DeadLetterEnvelope`, `DeadLetteredAt`, `Fault`, and `OriginalEnvelope` untouched).
   - If zero rows matched, simply **ROLLBACK** the transaction so the DLQ is completely untouched and sequence numbers don't churn!

> **Design Note:** Re-enqueuing non-matching rows in a single transaction preserves 100% durability (zero message loss even on crash) and keeps the queue 100% native Service Broker (zero polling/mirror tables).

### 2.2 Custom Error Routing (`DeadLetterEndpoint`)
- Optional `DeadLetterEndpoint` property on `EndpointTopologyDefinition` / `EndpointRoutingOptions`.
- `DeadLetterRouter` routes terminal dead-letters to the configured custom endpoint queue if set (validated to exist in topology, preventing silent cycles where an error endpoint points to itself).

---

## 3. Public API & WebUI Changes

### `ServiceBroker.Net.Abstractions` (`Management`)
Additive optional properties (nullable defaults = existing behavior):
- `DeadLetterReplayRequest`: `IReadOnlyList<Guid>? MessageIds = null`, `string? MessageType = null`, `DeadLetterReason? Reason = null`, `DateTimeOffset? OlderThanUtc = null`, `string? TargetEndpoint = null`.
- `DeadLetterPurgeRequest`: `IReadOnlyList<Guid>? MessageIds = null`, `string? MessageType = null`, `DeadLetterReason? Reason = null`, `DateTimeOffset? OlderThanUtc = null`.
- `DeadLetterPeekResponse`: add optional query filters (`messageType`, `reason`) on `GET /api/v1/endpoints/{name}/dlq`.
- `DeadLetterReplayResponse` / `DeadLetterPurgeResponse`: include `ScannedCount` and `SkippedCount` alongside replayed/purged counts.

### WebUI (`src/ServiceBroker.Net.Service/WebUi/monitoring.html`)
- Filter bar in the DLQ drawer (`MessageType`, `Reason`, `OlderThan`) and per-row selection checkboxes with **Replay Selected** / **Purge Selected** buttons (respecting `ReadOnlyMode` and RBAC from Feature `06`).

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Additive DTOs & Filter Matcher:**
   - Extend `DeadLetterReplayRequest`, `DeadLetterPurgeRequest`, and response DTOs additively in `Abstractions`.
   - Add pure `DeadLetterEntryFilter` helper (`Broker` or `Persistence`) matching IDs, URN type, `DeadLetterReason`, and timestamp bounds.
2. **Wave 2 — Transactional Selective Replay/Purge & Custom Error Routing (`Service`):**
   - Extend `IDeadLetterQueueStore` / `SqlDeadLetterQueueStore` with selective transactional receive/re-enqueue (rolling back on 0 matches).
   - Add `MaxDeadLetterScanCount` to `ManagementOptions` & `ServiceBrokerServiceDefaults`.
   - Add optional `DeadLetterEndpoint` support and cycle detection in `DeadLetterRouter` / `SqlServerTransportOptionsValidator`.
3. **Wave 3 — Management API & WebUI:**
   - Wire query filters in [`ManagementApiEndpoints.cs`](../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs) and update `WebUi/monitoring.html` checkboxes/filters.
4. **Wave 4 — Tests & Review:**
   - Unit + real SQL Server integration tests (including zero-match rollback, partial match preservation, cycle rejection, and custom error endpoint delivery).

---

## 5. Risks & Guardrails

- **Bounded Scan Memory:** Enforce `MaxDeadLetterScanCount` (default `5000`) and cap payload deserialization size so an oversized DLQ cannot OOM `ServiceBroker.Net.Service`.
- **Sequence Number / Ordering Preservation:** Re-enqueue non-matching items in original order inside the same SQL transaction.
- **No Error Loop Cycles:** Reject `DeadLetterEndpoint == EndpointName` or chains ending in a cycle during startup validation.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Filter combinations (`AND` semantics across `MessageIds`, `MessageType`, `Reason`, `OlderThanUtc`), corrupt non-JSON DLQ entry handling (`OriginalEnvelope == null`), error-routing cycle validation. |
| **Integration (SQL Server)** | Mixed DLQ of 10 messages (4 type A, 6 type B): replay only type A → 4 delivered to endpoint, 6 remain intact in DLQ; purge 2 specific `MessageIds` → exact 4 remain; 0 matches → transaction rolls back cleanly; custom `DeadLetterEndpoint` receives dead-letters. |
