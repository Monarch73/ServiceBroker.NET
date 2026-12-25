# Wave 3 — Embedded WebUI SPA Auth UX & Strict Script-Hash CSP

## Goal

Upgrade the embedded Monitoring & Operations WebUI SPA to eliminate `'unsafe-inline'` from `script-src` via a startup-computed SHA-256 script hash, integrate `/api/v1/auth/me` discovery, `sessionStorage`-only API-key / Bearer modals, OIDC sign-in/out, proxy-auth error notices, capability-driven button visibility, `401`/`403` error recovery, and `Blob`-based OpenAPI viewing — while preserving Feature #04's `Principal` column.

---

## Files to Create / Modify

### 1. Strict Script-Hash CSP & Cache Control (`src/ServiceBroker.Net.Service/WebUi/`)
- **Modify [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs)**:
  - Compute the UTF-8 SHA-256 base64 hash of the embedded `<script>...</script>` inner content once at startup.
  - Emit `Content-Security-Policy`:
    ```text
    default-src 'self'; script-src 'self' 'sha256-<base64>'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'
    ```
  - Emit `Cache-Control: no-store`.
  - Chain `.AllowAnonymous()` explicitly on `GET /` (serves purely static, data-free SPA shell).

### 2. Auth-Aware Embedded SPA (`src/ServiceBroker.Net.Service/WebUi/`)
- **Modify [`monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html)**:
  - Remove **all** inline `onclick="..."` and `onchange="..."` attributes; wire every control and tab button cleanly via `addEventListener` / `data-action` inside the single `<script>` block.
  - Add header `#authBadge` (showing authenticated principal + mode, hidden or minimal in `Anonymous` mode) and `#btnSignOut` button (clears `sessionStorage` in `ApiKey`/`JwtBearer` mode; calls `POST /api/v1/auth/logout` with CSRF header in `OpenIdConnect` mode).
  - Add accessible `#authOverlay` (`role="dialog" aria-modal="true"`) supporting all modes:
    - **`ApiKey`:** password input (`autocomplete="off"`) + Authenticate button storing key strictly under `sessionStorage` key `sb_mgmt_api_key`.
    - **`JwtBearer`:** password input (`autocomplete="off"`) + Authenticate button storing token strictly under `sessionStorage` key `sb_mgmt_bearer_token`.
    - **`OpenIdConnect`:** Sign in button (`window.location.assign(me.loginUrl)`) plus safe static banner when `?authError=oidc_failed` is present in query string.
    - **`ForwardedHeaders`:** non-interactive proxy-authentication-required notice + Retry button.
    - **Authenticated with zero roles (`!capabilities.canView`):** clear `403` insufficient-role notice + Sign Out button.
  - Add centralized `apiFetch(url, options)`:
    - Attaches `X-Requested-With: ServiceBrokerWebUi`.
    - Attaches `X-Api-Key` or `Authorization: Bearer <token>` from `sessionStorage` when set.
    - Never writes credentials to URLs, `localStorage`, or `document.cookie`.
    - On `401`, clears invalid stored token, re-queries `/api/v1/auth/me`, and re-opens `#authOverlay` cleanly.
  - Apply `capabilities` from `/api/v1/auth/me` to hide unauthorized mutation buttons (`#btnReplayAll`, `#btnPurgeDlq`, `#btnValidateTopology`, `#btnCleanup`, row `Cancel`, row `Retire`) and disable mutations under `ReadOnlyMode` / `!AllowAdministrativeDialogCleanup`.
  - Handle the OpenAPI link cleanly via `apiFetch('/openapi/v1.json')` + `Blob` object URL in `ApiKey`/`JwtBearer` mode (zero secrets in URLs), keeping direct navigation in `Anonymous`/`OpenIdConnect`/`ForwardedHeaders` modes.
  - Preserve Feature #04's `Principal` column (`<th>Principal</th>`, `colspan="6"`, `esc(c.authenticationScheme || 'None')`, `esc(c.principalId || '(anonymous)')`) and clear `403 Forbidden` messages via `formatApiError`.

### 3. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `MonitoringWebUiSecurityTests.cs`** covering:
  - CSP `script-src` contains exact `'sha256-<hash>'` matching the embedded `<script>` inner bytes and does **not** contain `'unsafe-inline'`.
  - `Cache-Control: no-store` header emitted on `GET /`.
  - Zero inline `onclick=` or `onchange=` attributes anywhere in `monitoring.html`.
  - Zero `localStorage` or `document.cookie` credential writes in `monitoring.html`.
  - Zero external `http://` or `https://` `<script>`/`<link>`/`@import` references.
  - `#authOverlay`, `#authBadge`, `#btnSignOut`, `sb_mgmt_api_key`, `sb_mgmt_bearer_token`, `X-Requested-With`, and Feature #04 `Principal` column (`colspan="6"`) are present.
- Update any existing WebUI test assertions only if they previously asserted `script-src 'self' 'unsafe-inline'`.

---

## Wave 3 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
