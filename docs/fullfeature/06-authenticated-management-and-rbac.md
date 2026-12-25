# 06 — Authenticated Management REST API, WebUI Auth & RBAC [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented across `Abstractions`, `Service` (`Configuration`, `Security`, `Management`, `Health`, `WebUi`, `Program.cs`) with 5 opt-in auth modes (`Anonymous`, `ApiKey`, `JwtBearer`, `OpenIdConnect`, `ForwardedHeaders`), hierarchical RBAC (`Viewer`, `Operator`, `Admin`, `PayloadReader`), CSRF & audit filters, strict SHA-256 script-hash CSP SPA, Kestrel E2E matrix, and Live Browser E2E via Chrome DevTools MCP (see execution plan [`docs/fullfeature/6/`](./6/README.md)). |
| **Priority** | **#6** (`v2.2` Security & Core Parity) |
| **Estimated Adoption Multiplier** | **8.5 / 10** — Complements Feature `04` to make production deployments acceptable to security/compliance teams without requiring bespoke sidecar auth proxies around port `:5000`. |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Service` (`Configuration`, `Management`, `WebUi`, `Program.cs`). |
| **Dependencies** | Shares auth primitives/options design with [`04-grpc-auth-and-endpoint-acls.md`](./04-grpc-auth-and-endpoint-acls.md) (prerequisite for tenant-scoped RBAC in [`16-multi-tenancy-and-virtual-hosts.md`](./16-multi-tenancy-and-virtual-hosts.md)). |
| **Breaking-Change Risk** | Low (opt-in; preserves existing `Anonymous` mode default for air-gapped internal networks). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

RabbitMQ's Management UI & HTTP API include built-in authentication and role tags (`monitoring`, `policymaker`, `management`, `administrator`). ServiceBroker.NET's WebUI (`/`), Management REST API (`/api/v1/*`), and OpenAPI spec are intentionally unauthenticated today (`ADR-012`), relying entirely on network isolation or an external reverse proxy.

---

## 2. Architecture & Design

### 2.1 Auth Modes (`ServiceBroker:Management:Auth`)
- **`Anonymous` (default for backward compatibility)** — preserves existing `ADR-012` internal-network behavior; emits startup `Warning` if bound outside loopback in `Production`.
- **`ApiKey`** — automation/CI access via `X-Api-Key` header (SHA-256 hashed, constant-time compare).
- **`JwtBearer`** — SSO/API tokens from corporate IdP (Entra ID, Keycloak, Okta).
- **`OpenIdConnect` (Cookie + OIDC)** — seamless browser login for human operators visiting the embedded WebUI SPA at `/`.
- **`ForwardedHeaders` / Proxy Trust** — optional explicit trusted proxy header mapping when deployed behind OAuth2-Proxy / Traefik ForwardAuth.

### 2.2 Role-Based Access Control (RBAC) Policies
| Policy | Mapped Roles | Permitted Endpoints |
| :--- | :--- | :--- |
| **`Viewer`** | `viewer`, `operator`, `admin` | `GET /api/v1/diagnostics/overview`, `GET /api/v1/subscriptions`, `GET /api/v1/topology/script`, `GET /api/v1/endpoints/{name}/dlq` (redacted unless `EnablePayloadInspection` + `PayloadReader`), `/` WebUI read views. |
| **`Operator`** | `operator`, `admin` | Everything in `Viewer` + `POST .../dlq/replay`, `DELETE .../dlq`, `DELETE /api/v1/subscriptions`, `POST /api/v1/topology/validate` (still respects `ReadOnlyMode`). |
| **`Admin`** | `admin` | Everything in `Operator` + `POST /api/v1/admin/cleanup-dialogs` (still requires `AllowAdministrativeDialogCleanup`) + payload inspection when authorized. |
| **`Health`** | Anonymous (always) | `/health/live` and `/health/ready` remain accessible to Kubernetes probes without credentials. |

### 2.3 WebUI Updates (`WebUi/monitoring.html`)
- Add `GET /api/v1/auth/me` returning current principal name, auth mode, and granted capabilities (`canReplayDlq`, `canPurgeDlq`, `canDeleteSubscriptions`, `canCleanupDialogs`, `canInspectPayloads`).
- Update [`src/ServiceBroker.Net.Service/WebUi/monitoring.html`](../../src/ServiceBroker.Net.Service/WebUi/monitoring.html) to:
  - Prompt/redirect cleanly on `401` (API-key entry modal for `ApiKey` mode or OIDC login button for `OpenIdConnect`).
  - Disable/hide mutation buttons based on `/api/v1/auth/me` capabilities (server remains authoritative!).
  - Display clear `403 Forbidden` messages via existing `formatApiError`.

---

## 3. Ordered Implementation Waves

1. **Wave 1 — Options, Validation & Policy Definitions:**
   - Extend `ManagementOptions` (or add sibling `ManagementAuthOptions` under `ServiceBroker:Management:Auth`) + `ManagementOptionsValidator`.
   - Define `ManagementAuthorizationPolicies` constants (`Viewer`, `Operator`, `Admin`).
2. **Wave 2 — Endpoint & WebUI Protection:**
   - Attach `.RequireAuthorization(policy)` per route group in [`ManagementApiEndpoints.cs`](../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs) and conditionally on `MonitoringWebUiEndpoints.cs`.
   - Add `GET /api/v1/auth/me` and optional auth audit logging (principal + action + outcome + `MessageId`/`EndpointName`, never payloads).
3. **Wave 3 — Embedded SPA UX (`WebUi/monitoring.html`):**
   - Integrate `/api/v1/auth/me`, login/API-key prompt flow, and role-aware button states while keeping strict CSP headers intact (`connect-src 'self'`, zero external CDN scripts).
4. **Wave 4 — Tests & Review:**
   - Unit & WebApplicationFactory tests covering every `(mode × role × endpoint)` matrix cell, verifying `/health/live` and `/health/ready` stay reachable, plus CSP and `ReadOnlyMode` precedence.

---

## 4. Risks & Guardrails

- **Cross-Port Isolation Preserved:** Port `:5001` (gRPC) still returns `404` for WebUI/Management/Auth routes; port `:5000` still returns `404` for gRPC routes.
- **No Browser Key Leakage:** In `ApiKey` mode, keep the key in `sessionStorage` (never URL query strings or cookies without `HttpOnly`/`Secure`/`SameSite=Strict`).
- **Defense in Depth:** `ReadOnlyMode=true` and `AllowAdministrativeDialogCleanup=false` ALWAYS override `Operator`/`Admin` RBAC roles.
- **Update `ADR-012`:** Amend `docs/spec/adr/ADR-012.md` to document opt-in auth while noting default internal-network `Anonymous` compatibility.

---

## 5. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit / Host (`WebApplicationFactory`)** | Full matrix: `Anonymous`, `ApiKey`, `JwtBearer` across `Viewer` / `Operator` / `Admin` for every `/api/v1/*` route; `401` when missing creds, `403` when insufficient role; `ReadOnlyMode` still returns `403` for `Admin`; `/health/live` & `/health/ready` return `200`/`503` without auth; `GET /api/v1/auth/me` never leaks secrets. |
| **WebUI / E2E** | Smoke test loading `/` under `ApiKey` mode, authenticating, confirming unauthorized mutation buttons are hidden and authorized actions succeed. |
