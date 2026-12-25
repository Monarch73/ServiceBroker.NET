# Wave 6 — Packaging Audit, Live Browser E2E (Chrome DevTools MCP) & Parallel Dual Review

## Goal

Run the full Release gate and 5-package NuGet validation audit, execute real **Live Browser E2E Verification via Chrome DevTools MCP** (headed/visible Chrome, zero Playwright dependency) against a running local `ServiceBroker.Net.Service` instance backed by SQL Server Testcontainers, obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #08.

---

## Step 1 — Release Build, Hygiene & 5-Package Audit

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.md`, `.html`, `.props`, and `.csproj` files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), and end with a trailing LF.
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Pack all 5 packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (delete immediately after inspection), passing `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` for the two outbox packages:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   Inspect every `.nupkg` / `.nuspec` (`<dependency id="..." />`) for bundled `README.md`, XML docs, and zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`, `Microsoft.AspNetCore.Authentication.*`).
6. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
7. Run SQL Server integration tests in Release (`SelectiveDlqAndErrorRoutingSqlIntegrationTests` + `Phase11ManagementIntegrationTests`).

---

## Step 2 — Live Browser E2E Verification via Chrome DevTools MCP (Headed/Visible Chrome, Zero Playwright)

Launch a temporary local `ServiceBroker.Net.Service` instance (`http://127.0.0.1:15080` / gRPC `15081`) backed by an isolated SQL Server Testcontainers DB with:
- Endpoints: `orders` (`DeadLetterEndpoint = "shared-errors"`), `billing`, `shared-errors`, `orders-recovery`.
- Seeded DLQ entries on `billing`: 2 `OrderSubmitted` (`RetryExhausted`), 2 `PaymentFailed` (`NonRetryableException`), 1 raw corrupt entry (`MessageId == null`); plus 1 redirected entry on `shared-errors` with `OriginalEndpoint = "orders"`.
- Auth: `ApiKey` mode with `viewer-user` (`viewer`) and `operator-user` (`operator`), `EnablePayloadInspection = false`.

Drive real Chrome via `chrome-devtools` MCP (`new_page`, `navigate_page`, `take_snapshot`, `take_screenshot`, `fill`, `click`, `handle_dialog`, `evaluate_script`, `list_console_messages`, `list_network_requests`, `close_page`). Note: call `take_screenshot` **without** `filePath` so inline offload works cleanly without workspace-root access denial.

1. Log in as `operator-user` -> verify Endpoints table shows `→ shared-errors` custom error-routing badge on `orders` and SVG topology renders cleanly.
2. Open **Dead-Letter Queues** tab (`billing`) -> verify all 5 rows (4 valid + 1 `(corrupt)`) render with checkboxes and `[REDACTED]` payloads.
3. Fill `#dlqFilterMessageType` + select `#dlqFilterReason = RetryExhausted` -> click `#btnApplyDlqFilters` -> verify filtered 2 rows + `scanned: 5` status text -> click `#btnClearDlqFilters`.
4. Check 1 valid `OrderSubmitted` row -> verify `#btnReplaySelected` updates to `Replay Selected (1)` -> enter `orders-recovery` in `#dlqTargetEndpoint` -> click `#btnReplaySelected` -> verify `#dlqActionNotice` reports `Replayed 1 message(s) (scanned: ..., skipped: ..., target: orders-recovery)` and 4 rows remain.
5. Check the `(corrupt)` row -> verify `#btnReplaySelected` stays disabled (`0` valid selected) while `#btnPurgeSelected` shows `Purge Selected (1)` -> click `#btnPurgeSelected`, accept confirm dialog -> verify `#dlqActionNotice` reports `Purged 1 DLQ message(s)` and 3 valid rows remain intact.
6. Switch `#dlqEndpointSelect` to `shared-errors` -> verify `OriginalEndpoint = orders` entry is visible and filterable by `#dlqFilterOriginalEndpoint`.
7. Sign out and log in as `viewer-user` -> verify `#dlqFilterBar` + Peek work while `#btnReplayAll`, `#btnReplaySelected`, `#btnPurgeDlq`, `#btnPurgeSelected`, and `#dlqTargetEndpoint` are hidden.
8. Quick `ReadOnlyMode = true` pass -> verify mutation buttons are disabled while filtering/peeking still work.
9. Assert `0` console errors and `0` CSP violations; close page and stop temporary host and container.

---

## Step 3 — Parallel Independent Dual Read-Only Review

Invoke in parallel (`EnableWriteTools: false`):
- `dotnet-reviewer`: standards, correctness, concurrency, SQL poison-handling safety, security/RBAC/CSRF/CSP, tests.
- `dotnet-clean-reviewer`: Clean Code, SOLID, DRY, namespace DAG compliance, maintainability.

If either reports any `Blocker` or `Major` finding, fix via `dotnet-implementer`, re-run Step 1 gates (plus Step 2 if WebUI changed), and re-review (max 3 rounds) until both return `PASS` (`0` Blocker, `0` Major).

---

## Step 4 — Status Closure

1. Update [`docs/fullfeature/8/README.md`](./README.md) status to `Implemented`.
2. Update [`docs/fullfeature/08-selective-dlq-and-error-routing.md`](../08-selective-dlq-and-error-routing.md) title/status to `[DONE]`.
3. Update [`docs/fullfeature/README.md`](../README.md) row `#08` to `**Done**`.
4. Verify clean `git status` (zero forbidden local agent/skill files, zero `artifacts/pack-check` directory). Do **not** run `git commit` automatically; present a suggested commit message to the user.
