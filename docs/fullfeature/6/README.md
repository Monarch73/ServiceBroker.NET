# Feature 06 Specification & Execution Plan: Authenticated Management API, WebUI Auth & RBAC

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/06-authenticated-management-and-rbac.md`](../06-authenticated-management-and-rbac.md)
- **Feature #04 Alignment Baseline:** [`docs/fullfeature/4/README.md`](../4/README.md) (shared credential/JWT option models, SHA-256 constant-time verifier, principal resolver, and non-colliding named auth schemes)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` remains enabled across all 5 packable packages.
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #06 operates strictly in the ASP.NET Core HTTP control plane (`:5000`), `Abstractions` Management DTOs, and embedded SPA (`WebUi/monitoring.html`). It requires **zero** SQL Server schema changes (`TopologyModel.CurrentSchemaVersion` remains `2`), zero DDL/grant changes, zero `Microsoft.Data.SqlClient` changes, and zero SQL Server version drops.
- **Wire Protocol:** Zero changes to [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto).
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `<EnablePackageValidation>true</EnablePackageValidation>`).

---

## 1. Goal & Scope

Protect `ServiceBroker.Net.Service`'s HTTP control plane (`:5000`: Management REST API `/api/v1/*`, OpenAPI `/openapi/v1.json`, and embedded Monitoring WebUI `/`) with all 5 opt-in authentication modes (`Anonymous`, `ApiKey`, `JwtBearer`, `OpenIdConnect`, `ForwardedHeaders`), hierarchical RBAC (`Viewer`, `Operator`, `Admin`, plus `PayloadReader` payload-inspection authorization), strict defense-in-depth overrides (`ReadOnlyMode`, `AllowAdministrativeDialogCleanup`, `EnablePayloadInspection`), always-anonymous Kubernetes probes (`/health/live`, `/health/ready`), structured audit logging, and an auth-aware strict script-hash CSP SPA — cleanly reusing Feature #04's security primitives and preserving full `:5000`/`:5001` dual-port isolation.

### In Scope
- **`ServiceBroker.Net.Abstractions` (`ServiceBroker.Net.Management`):**
  - Additive public DTOs: `ManagementCapabilitiesDto` and `ManagementAuthMeDto` (zero ASP.NET Core/SQL/gRPC dependencies).
- **`ServiceBroker.Net.Service`:**
  - Package addition in [`Directory.Packages.props`](../../../Directory.Packages.props) & [`ServiceBroker.Net.Service.csproj`](../../../src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj): `Microsoft.AspNetCore.Authentication.OpenIdConnect` `10.0.16`.
  - Unified security options under **`ServiceBroker:Security:Management`** (`BrokerSecurityOptions.Management`) + fail-closed `BrokerSecurityOptionsValidator` (`ValidateOnStart`).
  - All 5 authentication modes under non-colliding prefixed scheme names (`ServiceBrokerManagementApiKey`, `ServiceBrokerManagementJwtBearer`, `ServiceBrokerManagementCookie`, `ServiceBrokerManagementOidc`, `ServiceBrokerManagementForwardedHeaders`) with zero global `DefaultScheme`/`DefaultChallengeScheme`/`FallbackPolicy`.
  - Hierarchical RBAC policies (`Viewer`, `Operator`, `Admin`) with configurable IdP role mappings (`ManagementRoleMappingOptions`) and `PayloadReader` payload-inspection authorization across `GET /api/v1/endpoints/{name}/dlq`, `GET /api/v1/scheduled`, and `GET /api/v1/diagnostics/overview`.
  - Auth endpoints: `GET /api/v1/auth/me`, `GET /api/v1/auth/login` (OIDC + open-redirect guard), `POST /api/v1/auth/logout` (Cookie sign-out + CSRF guard).
  - Full Feature #03 coverage: `GET /api/v1/scheduled` (`Viewer` + payload-inspection RBAC), `DELETE /api/v1/scheduled/{tokenId}` (`Operator` + `ReadOnlyMode` override), and `CanCancelScheduled` on `/api/v1/auth/me`.
  - OpenAPI `GET /openapi/v1.json` protected under `Viewer` policy (including when `ConnectionStrings:ServiceBroker` is unconfigured); `/health/live` and `/health/ready` remain `.AllowAnonymous()`.
  - Cookie CSRF filter (`ManagementCsrfProtectionFilter`), RFC 7807 `ProblemDetails` `401`/`403` handler (`ManagementAuthorizationMiddlewareResultHandler`), and structured audit logs (`ServiceBrokerLogEventIds` `6101`–`6108`) + bounded-cardinality OTel metrics (`ServiceBrokerMetrics`).
  - Upgraded [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) (SHA-256 script-hash CSP eliminating `'unsafe-inline'` from `script-src`, `Cache-Control: no-store`) and [`monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html) (zero inline `onclick`/`onchange`, `/api/v1/auth/me` bootstrap, `sessionStorage`-only token storage, OIDC sign-in/out, Proxy-mode notice, capability-gated buttons, `401`/`403` handling, Feature #04 `Principal` column preserved).
- **Documentation, Tests & Live Browser E2E:**
  - Updated root `README.md`, `src/ServiceBroker.Net.Abstractions/README.md`, [`docs/spec/adr/ADR-012.md`](../../spec/adr/ADR-012.md), [`docs/spec/10-security.md`](../../spec/10-security.md), and [`docs/fullfeature/README.md`](../README.md).
  - Updated `ArchitectureGuardTests`, full zero-Docker in-process Kestrel E2E matrix (`ManagementSecurityKestrelE2ETests`), and **Live Browser E2E Verification via Chrome DevTools MCP** (zero Playwright dependency).

### Out of Scope
- Multi-tenant / virtual-host scoped RBAC (Feature #16).
- Persisted user database, password management, or self-service API key issuance UI.
- Altering gRPC `:5001` authentication or ACL behavior (Feature #04 remains intact and verified alongside Feature #06).
- SQL Server DDL/schema changes or `broker.proto` changes.

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (Default `Anonymous` Mode & Startup Warnings):** With `ServiceBroker:Security:Management:Mode = Anonymous` (default), existing Management API, OpenAPI, WebUI, and health endpoints behave identically with zero config changes. Starting outside `Development` in `Anonymous` mode emits `Warning` `EventId 6101` (`AnonymousManagementAuthWarning`). Starting outside `Development` with `RequireHttpsMetadata = false` (`JwtBearer`/`OpenIdConnect`) or `RequireHttpsForwardedProto = false` (`ForwardedHeaders`) emits `Warning` `EventId 6102` (`InsecureManagementAuthWarning`).
2. **AC-2 (`ApiKey` Mode & Constant-Time Verification):** In `ApiKey` mode, `X-Api-Key` (`BrokerSecurityHeaders.ManagementApiKeyHeaderName`) is verified against `Management.ApiKeys` via shared `ApiKeyHashVerifier.TryVerify` (single SHA-256 + full constant-time scan). Missing, empty, duplicate, disabled, or invalid keys return `401 Unauthorized` `ProblemDetails` with zero secret leakage.
3. **AC-3 (`JwtBearer` Mode):** In `JwtBearer` mode, `Microsoft.AspNetCore.Authentication.JwtBearer` validates signature, issuer, audience, and lifetime under named scheme `ServiceBrokerManagementJwtBearer`, resolving principal and roles/scopes via `BrokerPrincipalResolver.ResolveForManagement`. Invalid/expired/wrong-audience/wrong-issuer tokens return `401 Unauthorized` `ProblemDetails`.
4. **AC-4 (`OpenIdConnect` Cookie + OIDC Flow & CSRF Protection):** In `OpenIdConnect` mode:
   - `GET /api/v1/auth/login` challenges `ServiceBrokerManagementOidc` (Authorization Code + PKCE) and prevents open redirects on `returnUrl`.
   - Callback signs in `ServiceBrokerManagementCookie` (`HttpOnly`, `SameSite=Strict`, `Secure` per `RequireHttpsMetadata`, `SaveTokens = false`).
   - Unauthenticated `/api/v1/*` and `/openapi/v1.json` return `401` JSON `ProblemDetails` (never `302` HTML redirect).
   - `POST /api/v1/auth/logout` clears the cookie session and logs `EventId 6108`.
   - Mutating cookie-authenticated requests without `X-Requested-With: ServiceBrokerWebUi`, or with cross-site `Origin`/`Sec-Fetch-Site`, are rejected with `403 Forbidden` `ProblemDetails` and audit `EventId 6107`.
5. **AC-5 (`ForwardedHeaders` Fail-Closed Trusted Proxy Mode):** Startup validation fails if both `TrustedProxies` and `TrustedNetworks` are empty, or if `0.0.0.0/0` or `::/0` is configured. Requests from untrusted peer IPs fail with `401` even when sending spoofed `X-Forwarded-User`/`X-Forwarded-Roles`. Requests from trusted proxy IPs/CIDRs (including IPv4-mapped IPv6) with a valid single `UserHeaderName` and parsed `RolesHeaderName` authenticate and apply RBAC. Duplicate user headers or control chars (`\r`/`\n`/`\0`) fail with `401`.
6. **AC-6 (Full RBAC Matrix Including Feature #03 Scheduled Endpoints & OpenAPI):**
   - `Viewer` (`viewer`, `operator`, `admin`): `GET /api/v1/diagnostics/overview`, `GET /api/v1/subscriptions`, `GET /api/v1/topology/script`, `GET /api/v1/endpoints/{name}/dlq`, `GET /api/v1/scheduled`, `GET /openapi/v1.json`.
   - `Operator` (`operator`, `admin`): all `Viewer` routes + `POST /api/v1/topology/validate`, `POST /api/v1/endpoints/{name}/dlq/replay`, `DELETE /api/v1/endpoints/{name}/dlq`, `DELETE /api/v1/scheduled/{tokenId}`, `DELETE /api/v1/subscriptions`.
   - `Admin` (`admin`): all `Operator` routes + `POST /api/v1/admin/cleanup-dialogs`.
   - Custom IdP role names via `ManagementRoleMappingOptions` map cleanly to `Viewer`, `Operator`, `Admin`, and `PayloadReader`.
   - Insufficient role returns `403 Forbidden` `ProblemDetails`, logs `EventId 6105`, and increments `servicebroker.authz.denied`.
7. **AC-7 (Always-Anonymous Health Probes):** `/health/live` and `/health/ready` return `200`/`503` without credentials in **all 5** auth modes.
8. **AC-8 (`GET /api/v1/auth/me` Contract):** Always returns `200 OK` `ManagementAuthMeDto` with `Cache-Control: no-store`, exact `ManagementCapabilitiesDto` (including `CanCancelScheduled` and `CanInspectPayloads`), and optional `LoginUrl`/`LogoutUrl` (OIDC only). Never leaks API keys, hashes, JWTs, cookies, or config secrets.
9. **AC-9 (Payload Inspection RBAC):** When `ManagementOptions.EnablePayloadInspection = false`, payloads and sensitive headers are redacted for all roles including `Admin`/`PayloadReader`. When `EnablePayloadInspection = true` in authenticated modes, raw payloads/headers are returned on `GET /api/v1/endpoints/{name}/dlq` and `GET /api/v1/scheduled` (and `PayloadInspectionEnabled = true` on overview) **only** for `Admin` or `PayloadReader` (and for `Viewer` when `Anonymous`); regular `Viewer`/`Operator` receive redacted responses.
10. **AC-10 (Defense-in-Depth Operational Overrides):** `ManagementOptions.ReadOnlyMode = true` returns `403 Forbidden` for `Operator` and `Admin` on all 5 mutating routes (DLQ replay, DLQ purge, scheduled cancel, subscription delete, dialog cleanup) while `POST /api/v1/topology/validate` remains permitted. `ManagementOptions.AllowAdministrativeDialogCleanup = false` returns `403 Forbidden` even for `Admin` on `POST /api/v1/admin/cleanup-dialogs`.
11. **AC-11 (Structured Audit Logging & Bounded Metrics):** Sensitive management mutations log `EventId 6106` (`PrincipalId`, `Scheme`, `Action`, `Target`, `Outcome` — zero payloads/secrets). Auth attempts and denials emit `6103`/`6104`/`6105`/`6107`/`6108` and bounded-cardinality `servicebroker.auth.attempts` / `servicebroker.authz.denied` metrics.
12. **AC-12 (Dual-Port `:5000`/`:5001` Isolation & Simultaneous Dual-Plane Auth):** `:5001` returns `404` for `/`, `/api/v1/*`, `/api/v1/auth/*`, `/openapi/v1.json`, `/health/*`; `:5000` returns `404` for gRPC routes. Running gRPC `MutualTls` or `ApiKey` on `:5001` simultaneously with Management `ApiKey` or `JwtBearer` on `:5000` succeeds with zero scheme collision.
13. **AC-13 (WebUI SPA Auth UX & Strict Script-Hash CSP):** `GET /` serves `monitoring.html` with `Content-Security-Policy` containing `script-src 'self' 'sha256-...'` (zero `'unsafe-inline'` in `script-src`), `connect-src 'self'`, `frame-ancestors 'none'`, `Cache-Control: no-store`, zero external CDN scripts, and zero inline `onclick`/`onchange` handlers. SPA stores API key / Bearer token strictly in `sessionStorage` (never URL, `localStorage`, or `document.cookie`), hides unauthorized mutation buttons per `/api/v1/auth/me`, disables mutations under `ReadOnlyMode`, handles `401`/`403` cleanly via `formatApiError`, and preserves Feature #04's `Principal` column.
14. **AC-14 (Architecture Guards):** `ArchitectureGuardTests` enforces the updated acyclic DAG (`Management -> Security`), `WebUi` free of `Broker`/`Persistence`/`Grpc`/`SqlClient`, `Broker` free of ASP.NET Core/gRPC, and `Abstractions`/`Client` free of prohibited dependencies.
15. **AC-15 (Documentation Completeness):** Root `README.md`, `src/ServiceBroker.Net.Abstractions/README.md`, `docs/spec/adr/ADR-012.md`, `docs/spec/10-security.md`, and `docs/fullfeature/README.md` accurately reflect opt-in Management Auth & RBAC with pure LF line endings and zero broken relative links.
16. **AC-16 (Automated & Live Browser E2E Verification):** All unit and in-process Kestrel E2E tests pass in `dotnet test`, all 5 packable packages pass `dotnet pack --configuration Release --no-build` (`EnablePackageValidation=true`), and **Live Browser E2E Verification via Chrome DevTools MCP** passes with zero console errors and zero CSP violations.

---

## 3. Architectural Decisions & Trade-Offs

### D1. Unified Configuration Placement: `ServiceBroker:Security:Management`
- Place Management auth/RBAC configuration at **`ServiceBroker:Security:Management`** via `public ManagementSecurityOptions Management { get; set; } = new();` on [`BrokerSecurityOptions`](../../../src/ServiceBroker.Net.Service/Configuration/BrokerSecurityOptions.cs).
- **Why:** Reuses [`ApiKeyCredentialOptions`](../../../src/ServiceBroker.Net.Service/Configuration/ApiKeyCredentialOptions.cs), [`JwtBearerSecurityOptions`](../../../src/ServiceBroker.Net.Service/Configuration/JwtBearerSecurityOptions.cs), [`ApiKeyHashVerifier`](../../../src/ServiceBroker.Net.Service/Security/ApiKeyHashVerifier.cs), and [`BrokerPrincipalResolver`](../../../src/ServiceBroker.Net.Service/Security/BrokerPrincipalResolver.cs) cleanly under a single `Action<BrokerSecurityOptions>? configureSecurity = null` callback and validator; keeps [`ManagementOptions`](../../../src/ServiceBroker.Net.Service/Configuration/ManagementOptions.cs) purely operational with zero auth secrets mixed in.

### D2. Static Anonymous `GET /` & `200 OK` Discovery `GET /api/v1/auth/me`
- `GET /` remains `.AllowAnonymous()` because `monitoring.html` is a purely static, data-free SPA shell.
- `GET /api/v1/auth/me` is `.AllowAnonymous()`, explicitly sets `Cache-Control: no-store`, calls `await httpContext.AuthenticateAsync(activeScheme)` when `Mode != Anonymous`, and **always returns `200 OK`** with `ManagementAuthMeDto` (telling the SPA deterministically which login UI to render without emitting noisy `401` console errors on first load).
- Only emit `EventId 6104` from `/api/v1/auth/me` when credentials were *actually presented* and rejected. Every data/mutation endpoint and `/openapi/v1.json` still strictly returns `401`/`403` `ProblemDetails`.

### D3. Non-Colliding Named Auth Schemes & Zero Global Fallback Policy
- Add prefixed scheme names (`ServiceBrokerManagementApiKey`, `ServiceBrokerManagementJwtBearer`, `ServiceBrokerManagementCookie`, `ServiceBrokerManagementOidc`, `ServiceBrokerManagementForwardedHeaders`) to [`BrokerSecuritySchemes`](../../../src/ServiceBroker.Net.Service/Security/BrokerSecuritySchemes.cs).
- Register **zero** global `DefaultScheme`, `DefaultAuthenticateScheme`, `DefaultChallengeScheme`, `DefaultForbidScheme`, or `FallbackPolicy`.
- Attach `.AddAuthenticationSchemes(activeManagementScheme)` strictly to the `Viewer`/`Operator`/`Admin` authorization policies when `Mode != Anonymous`.

### D4. Fail-Closed `ForwardedHeaders` Mode (Raw TCP Peer Capture & `.NET 10` `KnownIPNetworks`)
- Startup validation requires >= 1 valid IP in `TrustedProxies` or CIDR in `TrustedNetworks` and rejects catch-all CIDRs (`0.0.0.0/0`, `::/0`).
- `UseServiceBrokerManagementSecurity()` captures the raw TCP peer `HttpContext.Connection.RemoteIpAddress` into `HttpContext.Items` **before** `UseForwardedHeaders` executes.
- Configure `ForwardedHeadersOptions` with `KnownProxies.Clear()`, `KnownIPNetworks.Clear()` (`.NET 10` property, not obsolete `KnownNetworks`), only configured trusted entries, `ForwardLimit = TrustForwardLimit`, and `ForwardedHeaders = XForwardedFor | XForwardedProto`.
- `ManagementForwardedHeadersAuthenticationHandler` checks the captured raw peer IP (normalizing IPv4-mapped IPv6 via `MapToIPv4()`) via `TrustedProxyMatcher` before reading `UserHeaderName`/`RolesHeaderName`, rejecting missing/empty/duplicate user headers and control characters (`\r`, `\n`, `\0`).

### D5. OpenIdConnect (Authorization Code + PKCE, Cookie & CSRF)
- Cookie (`ServiceBrokerManagementCookie`): `HttpOnly = true`, `SameSite = SameSiteMode.Strict`, `Path = "/"`, `IsEssential = true`, `SaveTokens = false`, `SecurePolicy = RequireHttpsMetadata ? Always : SameAsRequest`, JSON `401`/`403` events instead of `302` redirects.
- `GET /api/v1/auth/login?returnUrl=...` validates `returnUrl` against open redirects (must start with `/`, second char not `/` or `\`, no control chars; else `/`).
- `ManagementCsrfProtectionFilter` activates **only** on Cookie-authenticated `POST`/`PUT`/`PATCH`/`DELETE` requests: validates `Sec-Fetch-Site` (`same-origin`/`none` if present), `Origin` (scheme+host+port match if present), and requires `X-Requested-With: ServiceBrokerWebUi`.

### D6. Payload Inspection RBAC & Operational Overrides
- Effective payload inspection: `ManagementOptions.EnablePayloadInspection` in `Anonymous` mode; `ManagementOptions.EnablePayloadInspection && (HasAdmin || HasPayloadReader)` in authenticated modes.
- `ReadOnlyMode = true` and `AllowAdministrativeDialogCleanup = false` **always** override `Operator`/`Admin` roles (`403 Forbidden`).

### D7. Strict Script-Hash CSP (Eliminating `script-src 'unsafe-inline'`)
- Remove all inline `onclick`/`onchange` attributes from `WebUi/monitoring.html`; compute UTF-8 SHA-256 hash of the `<script>` inner content once at startup in `MonitoringWebUiEndpoints` and emit `script-src 'self' 'sha256-<base64>'` plus `Cache-Control: no-store`.

### D8. Single-Preview DI Wiring & Unconfigured Host Safety
- Reuse the single `previewSecurity` instance in [`ServiceBrokerServiceExtensions.AddServiceBrokerService`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs) to register both `AddServiceBrokerGrpcSecurity(previewSecurity.Grpc.Mode)` and `AddServiceBrokerManagementSecurity(previewSecurity.Management.Mode)`.
- Register `BrokerSecurityOptions` and `AddServiceBrokerManagementSecurity` in [`Program.cs`](../../../src/ServiceBroker.Net.Service/Program.cs)'s unconfigured `else` branch too, so `/openapi/v1.json` stays protected by `Viewer` even when `ConnectionStrings:ServiceBroker` is missing while `/health/live` and `/health/ready` stay anonymous.

---

## 4. Configuration Schema Example (`ServiceBroker:Security:Management`)

```json
{
  "ServiceBroker": {
    "Security": {
      "Management": {
        "Mode": "ApiKey",
        "Roles": {
          "ViewerRoles": ["viewer"],
          "OperatorRoles": ["operator"],
          "AdminRoles": ["admin"],
          "PayloadReaderRoles": ["payload-reader", "payloadreader"]
        },
        "ApiKeys": [
          {
            "Principal": "ci-ops",
            "KeySha256": "<64-char-hex-sha256>",
            "Roles": ["operator"],
            "Enabled": true
          }
        ],
        "JwtBearer": {
          "Authority": "https://login.example.com",
          "Audience": "servicebroker-management",
          "RequireHttpsMetadata": true,
          "ValidIssuers": ["https://login.example.com"],
          "PrincipalClaimTypes": ["preferred_username", "email", "sub"],
          "RoleClaimType": "role",
          "ScopeClaimType": "scope"
        },
        "OpenIdConnect": {
          "Authority": "https://login.example.com",
          "ClientId": "servicebroker-webui",
          "ClientSecret": "",
          "RequireHttpsMetadata": true,
          "CallbackPath": "/api/v1/auth/signin-oidc",
          "SignedOutCallbackPath": "/api/v1/auth/signout-callback-oidc",
          "Scopes": ["openid", "profile"],
          "PrincipalClaimTypes": ["preferred_username", "email", "name", "sub"],
          "RoleClaimType": "role",
          "GetClaimsFromUserInfoEndpoint": true,
          "CookieName": ".ServiceBroker.Management",
          "CookieExpiration": "08:00:00",
          "SlidingExpiration": true
        },
        "ForwardedHeaders": {
          "UserHeaderName": "X-Forwarded-User",
          "RolesHeaderName": "X-Forwarded-Roles",
          "RoleDelimiters": [",", ";", " "],
          "TrustedProxies": ["127.0.0.1", "::1"],
          "TrustedNetworks": ["10.244.0.0/16"],
          "TrustForwardLimit": 1,
          "RequireHttpsForwardedProto": true
        }
      }
    }
  }
}
```

---

## 5. DI Lifetimes, Audit Event IDs & Namespace DAG

### `ServiceBroker.Net.Service` DI Lifetimes
| Service | Lifetime | Namespace |
| :--- | :--- | :--- |
| `IValidateOptions<BrokerSecurityOptions>` (`BrokerSecurityOptionsValidator`) | `Singleton` | `Configuration` |
| `ManagementRoleEvaluator` | `Singleton` | `Security` |
| `TrustedProxyMatcher` | `Singleton` | `Security` |
| `BrokerPrincipalResolver` | `Singleton` | `Security` |
| `IAuthorizationHandler` (`ManagementRoleAuthorizationHandler`) | `Singleton` | `Security` |
| `IAuthorizationMiddlewareResultHandler` (`ManagementAuthorizationMiddlewareResultHandler`) | `Singleton` | `Security` |
| `IConfigureNamedOptions<JwtBearerOptions>` (`ManagementJwtBearerOptionsConfigurator`) | `Singleton` | `Security` |
| `IConfigureNamedOptions<CookieAuthenticationOptions>` (`ManagementCookieOptionsConfigurator`) | `Singleton` | `Security` |
| `IConfigureNamedOptions<OpenIdConnectOptions>` (`ManagementOidcOptionsConfigurator`) | `Singleton` | `Security` |
| `ManagementApiKeyAuthenticationHandler` / `ManagementForwardedHeadersAuthenticationHandler` | `Transient` (ASP.NET Core convention) | `Security` |
| `ManagementSecurityStartupHostedService` (`IHostedService`) | `Singleton` | `Security` |

### Structured Audit Log Event IDs (`ServiceBrokerLogEventIds`)
| EventId | Constant | Level | Purpose |
| :---: | :--- | :--- | :--- |
| `6101` | `AnonymousManagementAuthWarning` | `Warning` | `Management.Mode = Anonymous` outside `Development` |
| `6102` | `InsecureManagementAuthWarning` | `Warning` | Cleartext/HTTP metadata or forwarded-proto opt-out outside `Development` |
| `6103` | `ManagementAuthenticationSucceeded` | `Debug` | Principal authenticated on Management API |
| `6104` | `ManagementAuthenticationFailed` | `Warning` | Auth failed on Management API (scheme + reason + path, zero secrets) |
| `6105` | `ManagementAuthorizationDenied` | `Warning` | RBAC policy denied (principal + scheme + required role + method + path) |
| `6106` | `ManagementAuditOperationExecuted` | `Information` | Mutating management action audit (principal + scheme + action + target + outcome, zero payloads) |
| `6107` | `ManagementCsrfRejected` | `Warning` | Cookie-authenticated mutating request failed CSRF check |
| `6108` | `ManagementSessionSignedOut` | `Information` | OIDC/Cookie session signed out |

### Updated `ServiceBroker.Net.Service` Namespace DAG
```text
Infrastructure -> []
Configuration  -> [Infrastructure]
Security       -> [Infrastructure, Configuration]
Topology       -> [Infrastructure, Configuration]
Transport      -> [Infrastructure, Configuration]
Persistence    -> [Infrastructure, Configuration, Topology, Transport]
Broker         -> [Infrastructure, Configuration, Security, Topology, Transport, Persistence]
Grpc           -> [Broker, Configuration, Infrastructure, Security]
Health         -> [Broker, Configuration, Infrastructure, Persistence, Topology]
Management     -> [Broker, Configuration, Infrastructure, Persistence, Security, Topology, Transport]
WebUi          -> [Configuration]
Root           -> [all]
```

---

## 6. Execution Rules & 6-Wave Breakdown

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–5 MUST run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --filter TestCategory=Unit` (plus markdown/LF checks in Wave 4).
3. **Final Gate, Live Browser E2E & Parallel Dual Review (Wave 6):** Release build + all-5 `.nupkg` package validation audit, full Release unit/Kestrel E2E tests, **Live Browser E2E Verification via Chrome DevTools MCP** (against a temporary local `ServiceBroker.Net.Service` host process, zero Playwright dependency), parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure.
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-abstractions-options-validation-and-rbac-core.md`](./wave-1-abstractions-options-validation-and-rbac-core.md) | `dotnet-implementer` (sequential) | `ManagementCapabilitiesDto`, `ManagementAuthMeDto`, `OpenIdConnect` `10.0.16`, `EventId` `6101`–`6108`, `ServiceBroker:Security:Management` options & validator, `BrokerSecuritySchemes`, `ManagementRoleEvaluator`, `TrustedProxyMatcher`, DRY `JwtBearerOptionsHelper`, `BrokerPrincipalResolver.ResolveForManagement`, Wave 1 unit tests. | Format + Build + Pack (`Abstractions`) + Unit |
| **Wave 2** | [`wave-2-auth-handlers-policies-csrf-audit-and-endpoints.md`](./wave-2-auth-handlers-policies-csrf-audit-and-endpoints.md) | `dotnet-implementer` (sequential) | All 5 auth handlers/configurators, RBAC policies & ProblemDetails handler, startup warnings service, `UseServiceBrokerManagementSecurity` (raw peer capture + `KnownIPNetworks`), CSRF & audit filters, `/api/v1/auth/*`, route RBAC + payload inspection RBAC, `.AllowAnonymous()` health probes, `Program.cs` unconfigured OpenAPI protection, Wave 2 unit tests. | Format + Build + Unit |
| **Wave 3** | [`wave-3-webui-spa-auth-and-strict-csp.md`](./wave-3-webui-spa-auth-and-strict-csp.md) | `dotnet-implementer` (sequential) | `MonitoringWebUiEndpoints` SHA-256 script-hash CSP + `Cache-Control: no-store`, `monitoring.html` zero inline handlers, `/api/v1/auth/me` bootstrap, `sessionStorage` modal, OIDC/Proxy/403 states, capability-gated buttons, `Blob` OpenAPI viewer, Feature #04 `Principal` column preserved, Wave 3 unit tests. | Format + Build + Unit |
| **Wave 4** | [`wave-4-documentation-and-adr012-amendment.md`](./wave-4-documentation-and-adr012-amendment.md) | `dotnet-implementer` (sequential) | Update root `README.md`, `Abstractions/README.md`, `docs/spec/adr/ADR-012.md`, and `docs/spec/10-security.md`. | LF/Link check + Format + Build |
| **Wave 5** | [`wave-5-kestrel-e2e-matrix-and-architecture-guards.md`](./wave-5-kestrel-e2e-matrix-and-architecture-guards.md) | `dotnet-implementer` (sequential) | `ArchitectureGuardTests` (`Management -> Security`, `WebUi` isolation) and `ManagementSecurityKestrelE2ETests` (`5 modes × 6 roles × 14 routes`, OIDC PKCE/Cookie/CSRF, proxy anti-spoofing, simultaneous dual-port `:5000`/`:5001` auth, unconfigured OpenAPI, strict CSP). | Format + Build + Unit & Kestrel E2E |
| **Wave 6** | [`wave-6-packaging-live-browser-e2e-and-dual-review.md`](./wave-6-packaging-live-browser-e2e-and-dual-review.md) | Gate + Chrome DevTools MCP + Dual Reviewers (read-only) | Release gate + all-5 `.nupkg` audit, **Live Browser E2E via Chrome DevTools MCP**, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off + up to 3 fix rounds, status closure. | Full Release Gate + Browser E2E + Dual `PASS` |
