# Wave 5 — Architecture Guards & Comprehensive In-Process Kestrel E2E Matrix

## Goal

Update `ArchitectureGuardTests` for the `Management -> Security` DAG edge and `WebUi` isolation, and build a zero-Docker, real in-process Kestrel E2E matrix (`ManagementSecurityKestrelE2ETests`) exhaustively covering every `(mode × role × endpoint)` cell, OIDC PKCE/Cookie/CSRF, proxy anti-spoofing, defense-in-depth overrides, unconfigured-host OpenAPI protection, dual-port `:5000`/`:5001` simultaneous auth, and strict script-hash CSP.

---

## Files to Create / Modify

### 1. Architecture Guards (`src/ServiceBroker.Net.Tests/Unit/`)
- **Modify [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs)**:
  - In `ServiceInternalNamespacesRespectLayeredDependencyRules`, add `$"{nsPrefix}.Security"` to allowed dependencies of `$"{nsPrefix}.Management"`.
  - Add an explicit assertion confirming `ServiceBroker.Net.Service.WebUi` remains free of `Broker`, `Persistence`, `Grpc`, and `Microsoft.Data.SqlClient` imports.

### 2. In-Process Real Kestrel E2E Matrix (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `ManagementSecurityKestrelE2ETests.cs`** (`[TestCategory(TestCategories.Unit)]`, zero Docker, ephemeral loopback ports `0`, in-process ephemeral RSA/OIDC discovery & token server):
  1. **Full `(Mode × Role × Endpoint)` Matrix:**
     - Modes: `Anonymous`, `ApiKey`, `JwtBearer`, `OpenIdConnect` (real Authorization Code + PKCE token exchange + cookie issuance against in-process OIDC server), and `ForwardedHeaders` (trusted loopback proxy).
     - Roles: `Unauthenticated` (`401`), `ZeroRole` (`403`), `Viewer`, `Viewer+PayloadReader`, `Operator`, and `Admin`.
     - Routes (all 14):
       - `GET /api/v1/diagnostics/overview`
       - `GET /api/v1/subscriptions`
       - `GET /api/v1/topology/script`
       - `GET /api/v1/endpoints/{name}/dlq` (verifying redacted vs `PayloadReader`/`Admin`)
       - `GET /api/v1/scheduled` (verifying redacted vs `PayloadReader`/`Admin`)
       - `GET /openapi/v1.json` (`Viewer`)
       - `POST /api/v1/topology/validate` (`Operator`)
       - `POST /api/v1/endpoints/{name}/dlq/replay` (`Operator`)
       - `DELETE /api/v1/endpoints/{name}/dlq` (`Operator`)
       - `DELETE /api/v1/scheduled/{tokenId}` (`Operator`)
       - `DELETE /api/v1/subscriptions` (`Operator`)
       - `POST /api/v1/admin/cleanup-dialogs` (`Admin`)
       - `GET /api/v1/auth/me` (`200 OK`, `Cache-Control: no-store`, exact `ManagementCapabilitiesDto`, zero secrets)
       - `GET /health/live` & `GET /health/ready` (always anonymous `200`/`503`)
  2. **Defense-in-Depth Overrides:**
     - `ReadOnlyMode = true` returns `403` for `Admin` on all 5 mutating routes while `POST /api/v1/topology/validate` still returns `200`.
     - `AllowAdministrativeDialogCleanup = false` returns `403` even for `Admin` on `POST /api/v1/admin/cleanup-dialogs`.
     - `EnablePayloadInspection = false` redacts payloads even for `Admin` and `PayloadReader`.
  3. **OIDC Cookie, Logout, Open-Redirect & CSRF:**
     - `Set-Cookie` contains `HttpOnly` and `SameSite=Strict`.
     - Unauthenticated API calls return `401` JSON `ProblemDetails` (never `302`).
     - Open redirect (`returnUrl=https://evil.example`) falls back safely to `/`.
     - Cookie-authenticated `POST`/`DELETE` missing `X-Requested-With: ServiceBrokerWebUi`, or sending cross-site `Origin`/`Sec-Fetch-Site`, returns `403 Forbidden`.
     - `POST /api/v1/auth/logout` clears the cookie session cleanly.
  4. **`ForwardedHeaders` Anti-Spoofing:**
     - Untrusted peer IP sending `X-Forwarded-User: admin` + `X-Forwarded-Roles: admin` receives `401`.
     - Trusted loopback proxy with valid single header succeeds and enforces RBAC.
     - Duplicate user header or control characters (`\r`/`\n`/`\0`) receive `401`.
  5. **Dual-Port `:5000`/`:5001` Isolation & Simultaneous Dual-Plane Auth:**
     - Runs gRPC `MutualTls` (and separately `ApiKey`) on the gRPC port **simultaneously** with Management `ApiKey` (and `JwtBearer`) on the HTTP port.
     - Confirms gRPC RPCs authenticate on gRPC port, Management API authenticates on HTTP port, `/health/live` stays anonymous, gRPC port returns `404` for `/api/v1/*` and `/api/v1/auth/me`, and HTTP port returns `404` for `/servicebroker.v1.BrokerService/*`.
  6. **Unconfigured Host (`ConnectionStrings:ServiceBroker` empty) OpenAPI Protection:**
     - With `Management.Mode = ApiKey`, `/openapi/v1.json` returns `401` without a valid key while `/health/live` (`200`) and `/health/ready` (`503`) remain anonymous.
  7. **Strict Script-Hash CSP Header:**
     - `GET /` returns `200`, `Cache-Control: no-store`, and `Content-Security-Policy` containing `script-src 'self' 'sha256-...'` without `'unsafe-inline'` in `script-src`.

---

## Wave 5 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (includes updated `ArchitectureGuardTests` and `ManagementSecurityKestrelE2ETests`).
