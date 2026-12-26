# Wave 6 — Release Gate, Live Browser E2E (Chrome DevTools MCP) & Parallel Dual Review

## Goal

Run the full Release gate and 5-package NuGet validation audit, execute real **Live Browser E2E Verification via Chrome DevTools MCP** against a running local `ServiceBroker.Net.Service` instance showing both durable and ephemeral endpoints (zero Playwright dependency), obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #10.

---

## Step 1 — Release Build, Hygiene & 5-Package Audit

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.proto`, `.md`, `.html`, `.props`, and `.csproj` files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, and zero trailing whitespace.
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Pack all 5 packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (delete immediately after inspection), passing `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` for the two outbox packages:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   Inspect every `.nupkg` / `.nuspec` for bundled `README.md`, XML docs, and zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`, and zero `Microsoft.AspNetCore.Authentication.*`).
6. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
7. Run Release SQL integration regression pass (`TemporaryEndpointsSqlIntegrationTests`, `TopologyProvisioningIntegrationTests`, `SelectiveDlqAndErrorRoutingSqlIntegrationTests`).

---

## Step 2 — Live Browser E2E Verification via Chrome DevTools MCP

Zero Playwright dependency required. Launch a temporary local `ServiceBroker.Net.Service` host process (`BypassSandbox: true`, backed by an isolated SQL Server Testcontainers DB) with:
- 1 durable receive endpoint: `orders`.
- 2 connected temporary fan-out clients:
  - Client A: `TemporaryEndpoint("cache-sync", ...)` (`EnableDeadLetterQueue = false`).
  - Client B: `TemporaryEndpoint("audit-fanout", ...)` (`EnableDeadLetterQueue = true`).

Drive visible Chrome via `chrome-devtools` MCP (`new_page`, `navigate_page`, `take_snapshot`, `take_screenshot` **without** `filePath`, `evaluate_script`, `list_console_messages`, `list_network_requests`, `close_page`):

1. **Initial Load & Visual Separation:**
   - `#kpiEphemeral` displays `2`.
   - Durable `#endpointsBody` shows `orders` only (no `tmp-*` rows mixed in).
   - Visually separated `#ephemeralEndpointsCard` / `#ephemeralEndpointsBody` displays both `tmp-cache-sync-*` and `tmp-audit-fanout-*` with `.badge-ephemeral` (`Ephemeral`), Owner Instance, Status, Queue, Depth, and UTC expiry + remaining TTL.
2. **DLQ Gating:**
   - `tmp-cache-sync-*` (`EnableDeadLetterQueue = false`) displays `Disabled` in the DLQ column, disables/omits `Inspect DLQ`, and is excluded from `#dlqEndpointSelect`.
   - `tmp-audit-fanout-*` (`EnableDeadLetterQueue = true`) permits DLQ inspection and appears in `#dlqEndpointSelect`.
3. **Pipeline SVG Distinction:**
   - Confirm `renderPipelineSvg` renders ephemeral nodes distinctly (violet dashed stroke, `[Ephemeral]` label, and muted `No DLQ` node for `tmp-cache-sync-*`).
4. **Live Graceful Removal:**
   - Gracefully stop Client A (`tmp-cache-sync-*`), refresh the WebUI, and verify `#kpiEphemeral` drops to `1` and `tmp-cache-sync-*` disappears cleanly while `orders` and `tmp-audit-fanout-*` remain visible.
5. **CSP, Console & Screenshot Evidence:**
   - `list_console_messages` reports `0` errors and `0` CSP violations across the entire walkthrough.
   - `evaluate_script` confirms `0` inline `onclick`/`onchange` attributes in the DOM.
   - Call `take_screenshot` **without** `filePath` to capture visual verification evidence (do not write screenshots into the git repo).
6. **Clean Teardown:**
   - Close the browser tab (`close_page`), stop Client B and the temporary `ServiceBroker.Net.Service` host process, and dispose the temporary SQL Server container.

---

## Step 3 — Parallel Independent Dual Read-Only Review

Launch in parallel (both strictly read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-18`, C# 14 / .NET 10 standards, additive Protobuf fields, SHA-256 slug generation bounds, `sp_getapplock` atomic cap check, zero `WITH CLEANUP` anywhere in teardown/reaping, `ValidateOnly` fail-closed guardrail, Feature #04 ACL + `OwnerPrincipalId`/`OwnerInstanceId` ownership checks, cardinality-safe `"tmp:*"` metrics, DLQ-less semantics + Feature #08/#09 preservation, strict SHA-256 script-hash CSP, and test determinism.
- **`dotnet-clean-reviewer`:** Verify SOLID principles, clean isolation between durable `BrokerEngine._currentModel` and temporary endpoints, unified 6-step teardown helper without duplication, zero new namespaces or DAG edge changes, DI lifetimes, naming, and maintainability.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers return **`PASS`** (`0` Blocker, `0` Major).

---

## Step 4 — Status Closure

1. Update `docs/fullfeature/10/README.md` status from `Draft (Ready for Implementation)` to `Implemented`.
2. Tag `docs/fullfeature/10-temporary-fanout-endpoints.md` with `[DONE]` and add the `Status` row (matching Features #01–#09).
3. Update `docs/fullfeature/README.md` row `#10` from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill artifacts (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) and zero temp folders (`artifacts/pack-check`).
5. Do **not** run `git commit` automatically; provide a concise one-line suggested commit message to the user.
