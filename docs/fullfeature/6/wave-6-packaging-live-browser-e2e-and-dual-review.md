# Wave 6 — Packaging Audit, Live Browser E2E (Chrome DevTools MCP) & Parallel Dual Review

## Goal

Run the full Release gate and 5-package NuGet validation audit, execute real **Live Browser E2E Verification via Chrome DevTools MCP** against a running local `ServiceBroker.Net.Service` instance (zero Playwright dependency), obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #06.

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
   Inspect every `.nupkg` / `.nuspec` (`<dependency id="..." />`) for bundled `README.md`, XML docs, and zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`, and zero `Microsoft.AspNetCore.Authentication.*` in any of the 5 packages).
6. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
7. If Docker is online, run a regression pass of SQL Server integration tests (`GrpcSecuritySqlIntegrationTests`, `Phase11ManagementIntegrationTests`, `Phase12ProductionReadinessIntegrationTests`).

---

## Step 2 — Live Browser E2E Verification via Chrome DevTools MCP

Zero Playwright dependency required. Launch a temporary local `ServiceBroker.Net.Service` host process on the host (`BypassSandbox: true`, e.g., HTTP `http://127.0.0.1:15000` / gRPC `15001` backed by a local isolated SQL Server / Testcontainers DB) configured with:
- `ServiceBroker:Security:Management:Mode = ApiKey` with 3 SHA-256 hashed keys:
  - `viewer-user` (`roles: ["viewer"]`)
  - `operator-user` (`roles: ["operator"]`)
  - `admin-user` (`roles: ["admin"]`)
- `ServiceBroker:Management:AllowAdministrativeDialogCleanup = true`
- `ServiceBroker:Management:EnablePayloadInspection = true`
(Plus a second quick pass with `ServiceBroker:Management:ReadOnlyMode = true`.)

Drive real Chrome via `chrome-devtools` MCP (`new_page`, `navigate_page`, `take_snapshot`, `take_screenshot`, `fill`, `click`, `evaluate_script`, `list_console_messages`, `list_network_requests`, `close_page`):

1. **Unauthenticated load (`/`):**
   - `#authOverlay` modal is visible; `/api/v1/auth/me` returned `200 OK` (`isAuthenticated: false`, `authMode: "ApiKey"`).
   - Zero console errors and zero CSP violations.
   - URL, `document.cookie`, and `localStorage` contain zero secrets.
2. **Invalid API key:**
   - Submitting a wrong key shows a clear `401` error without echoing the rejected key.
3. **`viewer-user` login:**
   - `#authBadge` displays `viewer-user`.
   - `evaluate_script` confirms key is stored strictly in `sessionStorage` (`sb_mgmt_api_key`), `localStorage.length === 0`, and `document.cookie === ""`.
   - KPIs and endpoints load; all mutation buttons (`#btnReplayAll`, `#btnPurgeDlq`, `#btnValidateTopology`, `#btnCleanup`, row `Cancel`, row `Retire`) are hidden.
   - Calling `POST /api/v1/admin/cleanup-dialogs` directly returns `403 Forbidden`.
   - DLQ / Scheduled payload inspection remains redacted for `viewer-user`.
4. **`operator-user` login (after clicking Sign Out):**
   - Sign Out clears `sessionStorage` and re-opens `#authOverlay`.
   - Logging in as `operator-user` shows operator buttons while `#btnCleanup` stays hidden.
   - Clicking `Run ValidateOnly Audit` completes with `200 OK` and updates `#validateOutput`.
5. **`admin-user` login:**
   - `#btnCleanup` is visible and enabled; `CanInspectPayloads` is `true` in `/api/v1/auth/me`.
   - Anonymous `fetch('/health/live')` and `fetch('/health/ready')` return `200 OK` without `X-Api-Key`.
6. **`ReadOnlyMode = true` verification:**
   - Restart temporary host with `ReadOnlyMode = true`, reload as `admin-user`, verify `Read-Only Mode` badge appears and mutation buttons are disabled.
7. **Console, CSP & Visual Evidence:**
   - `list_console_messages` confirms `0` errors and `0` CSP violations across the full walkthrough.
   - Save verification screenshot(s) strictly under `<appDataDir>/brain/<conversation-id>/scratch/` (never inside the git repo).
8. **Teardown:**
   - Close the browser tab (`close_page`) and stop the temporary `ServiceBroker.Net.Service` host process (and disposable container if created).

---

## Step 3 — Parallel Independent Dual Read-Only Review

Launch in parallel (both strictly read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-16`, C# 14 / .NET 10 standards, fail-closed `ForwardedHeaders` raw-peer capture + `KnownIPNetworks` + catch-all CIDR rejection, constant-time `ApiKeyHashVerifier` reuse, OIDC Auth Code + PKCE / `HttpOnly`+`SameSite=Strict` cookie / open-redirect / CSRF protection, payload-inspection RBAC, `ReadOnlyMode`/`AllowAdministrativeDialogCleanup` defense-in-depth, zero secret leakage, bounded-cardinality metrics, strict SHA-256 script-hash CSP, and test determinism.
- **`dotnet-clean-reviewer`:** Verify SOLID principles, DRY (`JwtBearerOptionsHelper`, shared `ValidateApiKeys`/`ValidateJwtBearer`, shared `ApiKeyHashVerifier` & `BrokerPrincipalResolver`), `Management -> Security` DAG cleanliness, zero `WebUi` or `Broker` coupling, zero `BuildServiceProvider()`, DI lifetimes, and maintainability.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers sign off with **`0` Blocker, `0` Major**.

---

## Step 4 — Status Closure

1. Update `docs/fullfeature/6/README.md` status from `Draft (Ready for Implementation)` to `Implemented`.
2. Tag `docs/fullfeature/06-authenticated-management-and-rbac.md` with `[DONE]` and add the `Status` row (matching Features #01–#04).
3. Update `docs/fullfeature/README.md` row `#06` from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill artifacts (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) and zero temp folders (`artifacts/pack-check`).
5. Do **not** run `git commit` automatically; provide a concise one-line suggested commit message to the user.
