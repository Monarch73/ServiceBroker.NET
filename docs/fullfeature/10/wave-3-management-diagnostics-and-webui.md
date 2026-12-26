# Wave 3 — Management Diagnostics & WebUI Ephemeral Separation

## Goal

Surface temporary fan-out endpoints cleanly in the Management REST API (`GET /api/v1/diagnostics/overview`), guard DLQ endpoints against DLQ-less temporary endpoints (`404 Not Found`), and update [`WebUi/monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html) with a visually separated Ephemeral Fan-Out Endpoints card, `.badge-ephemeral` badge, UTC expiry + remaining TTL, DLQ gating, and distinct SVG pipeline styling — while keeping zero inline event handlers and strict startup SHA-256 script-hash CSP intact.

---

## 1. Files to Modify (3)

### 1. `src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs`
- Inject `ITemporaryEndpointStore? temporaryEndpointStore = null` (keeping existing test constructors compatible via optional parameter, or updating composition root & unit tests cleanly).
- Merge rows from `ITemporaryEndpointStore.ListAsync(model.SchemaName, cancellationToken)` into `BuildEndpointDiagnostics(...)`:
  - Map `IsTemporary = true`, `ExpiresAtUtc = record.ExpiresAtUtc`, `OwnerInstanceId = record.OwnerInstanceId`, `HasDeadLetterQueue = record.DeadLetterQueueName is not null`.
  - Populate `QueueDepth` and `DeadLetterDepth` (0 when `!HasDeadLetterQueue`) from `BrokerDiagnosticsCatalogSnapshot.QueueStats`.
  - Add every temporary `QueueName` (and non-null `DeadLetterQueueName`) to `seenQueueNames` so discovered-queue logic never misclassifies an ephemeral queue as a durable endpoint.
  - Sort durable endpoints before temporary endpoints (deterministically by `EndpointName`).

### 2. `src/ServiceBroker.Net.Service/Management/DeadLetterManagementService.cs`
- Check `ITemporaryEndpointStore.GetByNameAsync(...)` when resolving DLQ inspect/replay/purge targets.
- When the target is a temporary endpoint with `DeadLetterQueueName is null` (`HasDeadLetterQueue == false`), throw `ManagementResourceNotFoundException` (`404 Not Found`) with a clear message stating that dead-letter queue storage is disabled for this temporary endpoint.

### 3. `src/ServiceBroker.Net.Service/WebUi/monitoring.html`
Preserve strict CSP compatibility with [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) (single `<script>` tag, zero inline `onclick`/`onchange` attributes, zero external assets, all dynamic content escaped via `esc(...)`):

1. **KPI Card:** Add `#kpiEphemeral` showing count of active/draining temporary fan-out endpoints.
2. **Visual Separation:**
   - Existing **Receive Endpoints & Native Queues** table (`#endpointsBody`) renders **durable** endpoints only (`!ep.isTemporary`).
   - New visually separated **Ephemeral Fan-Out Endpoints** card (`#ephemeralEndpointsCard` / `#ephemeralEndpointsBody`) renders **temporary** endpoints (`ep.isTemporary`), showing:
     - `.badge-ephemeral` (`Ephemeral`) badge (distinct violet pill styling)
     - Endpoint slug
     - Owner Instance (`ownerInstanceId`)
     - Status (`Active` / `Draining` / receive state)
     - SQL Queue name & Queue Depth
     - UTC expiry timestamp + human-readable remaining TTL (e.g., `4m 12s` or `Expired`)
     - DLQ column: `Disabled` muted badge when `!hasDeadLetterQueue`, or depth + gated `Inspect DLQ` button (respecting Feature #06 RBAC capabilities) when `hasDeadLetterQueue === true`.
3. **DLQ Dropdown (`#dlqEndpointSelect`):** Exclude temporary endpoints where `hasDeadLetterQueue === false`.
4. **Pipeline SVG (`renderPipelineSvg`):** Render temporary endpoints with violet dashed stroke, `[Ephemeral]` label, and muted `No DLQ` node when `!hasDeadLetterQueue`.
5. **Event Wiring:** Attach all click/change handlers strictly via `addEventListener` inside the single `<script>` block (zero inline event handlers).

---

## 2. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/TemporaryEndpointManagementAndWebUiUnitTests.cs`** covering:
- `PipelineDiagnosticsService.GetOverviewAsync` merges temporary endpoints with `IsTemporary = true`, `ExpiresAtUtc`, `OwnerInstanceId`, and `HasDeadLetterQueue`, sorts durable before temporary, and does **not** misclassify temporary queues as discovered durable endpoints.
- `DeadLetterManagementService` returns `ManagementResourceNotFoundException` (`404`) for inspect, replay, and purge on DLQ-less temporary endpoints, while permitting DLQ operations when `HasDeadLetterQueue == true`.
- `monitoring.html` structural & CSP hygiene assertions:
  - Contains `#kpiEphemeral`, `#ephemeralEndpointsCard`, `#ephemeralEndpointsBody`, `.badge-ephemeral`, and `No DLQ` / `Ephemeral` rendering markers.
  - Contains exactly **one** `<script>` block.
  - Contains **zero** inline event attributes (`onclick=`, `onchange=`, `onsubmit=`, etc.).
  - Contains zero external CDN `<script>`/`<link>` tags and zero third-party trademarks.

---

## 3. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (all green).
