# Wave 3 — Management REST API Query Filters, Audit Enrichment & WebUI DLQ Controls

## Goal

Expose selective DLQ query filter parameters on `GET /api/v1/endpoints/{name}/dlq`, enrich sanitized `EventId 6106` audit targets for selective Replay/Purge and `TargetEndpoint`, add full DLQ filter bar / checkbox selection / Replay Selected / Purge Selected / custom `DeadLetterEndpoint` badge support to `WebUi/monitoring.html` with zero inline event handlers (preserving strict SHA-256 script-hash CSP), and verify with unit & Kestrel HTTP tests.

---

## Files to Create (1)

### 1. `src/ServiceBroker.Net.Tests/Unit/SelectiveDlqApiAndWebUiUnitTests.cs`
Tests covering:
- Kestrel HTTP tests for `GET /api/v1/endpoints/{name}/dlq` with query filters (`messageType`, `reason`, `olderThanUtc`, `newerThanUtc`, `originalEndpoint`):
  - Valid filters -> `200 OK` with `ScannedCount` and `HasMore`.
  - `newerThanUtc > olderThanUtc` -> `400 Bad Request` `ProblemDetails`.
  - Invalid `reason` -> `400 Bad Request`.
  - Payload redaction preserved for `Viewer` and exposed for `PayloadReader`/`Admin`.
- Kestrel HTTP tests for selective `POST /api/v1/endpoints/{name}/dlq/replay` and `DELETE /api/v1/endpoints/{name}/dlq`:
  - `Viewer` -> `403 Forbidden`.
  - `Operator` -> `200 OK`.
  - `ReadOnlyMode = true` -> `403 Forbidden`.
  - Cookie CSRF missing `X-Requested-With: ServiceBrokerWebUi` -> `403 Forbidden`.
- `ManagementAuditEndpointFilter` unit tests asserting `EventId 6106` logs sanitized targets (`endpoint:{name}`, `endpoint:{name}[filtered]`, `endpoint:{name}->target:{targetEndpoint}`, `endpoint:{name}->target:{targetEndpoint}[filtered]`) with zero payloads/headers and within `MaxTargetLength = 128`.
- WebUI HTML & CSP assertions:
  - Zero inline `onclick`/`onchange`/`oninput` (or any `on*=`) attributes in `monitoring.html`.
  - Valid SHA-256 `script-src` header without `'unsafe-inline'`.
  - Presence of all new DLQ filter and selection element IDs.

---

## Files to Modify (3)

### 1. [`src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs)
- Update `PeekEndpointDlqAsync` to accept:
  - `[FromQuery] string? messageType`
  - `[FromQuery] DeadLetterReason? reason`
  - `[FromQuery] DateTimeOffset? olderThanUtc`
  - `[FromQuery] DateTimeOffset? newerThanUtc`
  - `[FromQuery] string? originalEndpoint`
- Construct `new DeadLetterPeekQuery(messageType, reason, olderThanUtc, newerThanUtc, originalEndpoint)` and pass to `deadLetters.PeekDeadLettersAsync(name, maxCount, payloadInspectionAuthorized, query, ct)`.

### 2. [`src/ServiceBroker.Net.Service/Management/ManagementAuditEndpointFilter.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementAuditEndpointFilter.cs)
- Enrich `ResolveSanitizedTarget` without ever logging message bodies, headers, or secrets:
  - `DeadLetterReplayRequest`:
    - `endpoint:{name}` (unfiltered, default target)
    - `endpoint:{name}[filtered]` (any filter active, default target)
    - `endpoint:{name}->target:{targetEndpoint}` (unfiltered, explicit target)
    - `endpoint:{name}->target:{targetEndpoint}[filtered]` (filtered, explicit target)
  - `DeadLetterPurgeRequest`:
    - `endpoint:{name}` (unfiltered)
    - `endpoint:{name}[filtered]` (any filter or `QueueEntryKeys` active)
- Keep existing `MaxTargetLength = 128` truncation and sanitization rules.

### 3. [`src/ServiceBroker.Net.Service/WebUi/monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html)
- **Strict CSP Invariant:** ALL event wiring uses `addEventListener` / delegated `click` and `change` listeners inside the single `<script>` block — **zero** inline `onclick`/`onchange`/`oninput` attributes anywhere in HTML or JS template strings.
- **Overview Endpoints Table & SVG Topology Diagram:**
  - Show custom `DeadLetterEndpoint` badge (`→ {ep.deadLetterEndpoint}`) when `ep.deadLetterEndpoint` is non-empty.
- **DLQ Tab (`#tab-dlq`):**
  - Filter bar (`#dlqFilterBar`):
    - `#dlqFilterMessageType` (text input for URN)
    - `#dlqFilterReason` (select dropdown matching `DeadLetterReason` enum names)
    - `#dlqFilterOriginalEndpoint` (text input)
    - `#dlqFilterNewerThan` (UTC ISO-8601 / datetime input)
    - `#dlqFilterOlderThan` (UTC ISO-8601 / datetime input)
    - `#btnApplyDlqFilters`
    - `#btnClearDlqFilters`
    - `#dlqTargetEndpoint` (optional replay target override input)
  - Selection & action controls:
    - `#dlqSelectAll` (select/deselect all visible rows)
    - Per-row `.dlq-row-select` checkboxes carrying `data-message-id`, `data-conv-handle`, and `data-seq`
    - `#btnReplaySelected` (shows `Replay Selected (N)`; disabled when `0` valid `messageId` rows are selected)
    - `#btnPurgeSelected` (shows `Purge Selected (N)`; supports both valid `messageIds` and corrupt rows via `queueEntryKeys`; prompts confirmation dialog before dispatch)
    - `#btnReplayAll` (passes active filters + optional `targetEndpoint`)
    - `#btnPurgeDlq` (passes active filters + confirmation)
  - Status & provenance:
    - `#dlqActionNotice` displaying `scannedCount`, `hasMore`, `skippedCount`, `targetEndpoint`, and replay/purge result counts.
    - `originalEndpoint` provenance column/badge when `m.originalEndpoint !== d.endpointName`.
  - **RBAC & `ReadOnlyMode` gating (`applyCapabilities()`):**
    - `Viewer`: hides `#dlqTargetEndpoint`, `#btnReplayAll`, `#btnReplaySelected`, `#btnPurgeDlq`, `#btnPurgeSelected` (while keeping `#dlqFilterBar` and Peek usable).
    - `ReadOnlyMode = true`: disables all mutation buttons while keeping filtering/peeking active.
    - Render corrupt rows cleanly as `(corrupt)` with `data-message-id=""`, allowing Purge Selected via `queueEntryKeys` while keeping Replay Selected disabled if only corrupt rows are checked.

---

## Deterministic Gate (Wave 3)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
