# 10 - Security

**Document ID:** `SPEC-10`
**Status:** Draft (Specification v2.0 — Client–Server Architecture)
**Scope:** Client zero-SQL-credential boundary, least-privilege SQL Server permissions for `ServiceBroker.Net.Service`, Client↔Service gRPC transport security, Monitoring WebUI & Management API authentication/RBAC/CSRF/CSP security boundary, SQL injection/XXE prevention, sensitive data redaction, credential management, and TestBench isolation.

---

## 1. Threat Model Summary

ServiceBroker.NET v2.0 enforces clean security boundaries across four zones—**Client Applications**, **`ServiceBroker.Net.Service`**, **Microsoft SQL Server**, and non-production **`ServiceBroker.Net.TestBench`**:

1. **Over-Privileged Microservices / Credential Sprawl:** Eliminated for clients by `ADR-011`—`ServiceBroker.Net.Client` apps hold **zero SQL Server credentials** and need zero SQL network connectivity. Only `ServiceBroker.Net.Service` authenticates to SQL Server.
2. **Over-Privileged Broker Runtime Login:** Running `ServiceBroker.Net.Service` in production as `db_owner` or `db_ddladmin` solely to auto-create queues (mitigated by `ProvisioningMode.ValidateOnly` / `None` + Management API offline script export, `NFR-009`).
3. **Monitoring WebUI / Management API Exposure (`ADR-012`):** In its default `Anonymous` mode, exposing port `5000` to an untrusted/public network would leak pipeline topology metadata or allow unauthorized DLQ replay/purge (mitigated by strict internal-network deployment boundary, startup `Warning` `EventId 6101` outside `Development`, opt-in authentication & RBAC under `ServiceBroker:Security:Management`, independent HTTP vs. gRPC port binding, optional `ReadOnlyMode`, metadata-only default, gated `AllowAdministrativeDialogCleanup`, and strict script-hash CSP).
4. **SQL Injection via Dynamic Topology Names:** Malicious or malformed schema, endpoint, or service names injected via client `RegisterEndpoint` or configuration into DDL or `SEND`/`RECEIVE` T-SQL (`NFR-010`).
5. **XML External Entity (XXE) Injection:** Malicious or unexpected XML payloads in Service Broker `Error` system messages.
6. **Credential & PII Leakage:** SQL passwords, bearer tokens, or sensitive message payloads (PII, payment data) leaking into logs, traces, health checks, cross-service fault responses, or the Monitoring WebUI (`NFR-011`).
7. **Unencrypted Network Traffic:** Plaintext Client↔Service gRPC traffic, Service↔SQL traffic, or cross-instance Service Broker TCP `4022` traffic.
8. **Accidental TestBench Misuse:** Deploying `ServiceBroker.Net.TestBench` (which holds elevated SQL access for fault injection and MCP tools) into production or targeting a production database (`NFR-022`).

---

## 2. Zero Client SQL Privileges & Least-Privilege SQL Roles for `Service` (`NFR-009`)

### 2.1 Zero SQL Privileges on `ServiceBroker.Net.Client`
- Consuming and publishing applications using `ServiceBroker.Net.Client` require **no SQL Server login, no connection string, and no firewall route to port `1433`**.

### 2.2 Recommended Two-Role SQL Architecture for `ServiceBroker.Net.Service`
1. **Provisioner Role (`[sb_provisioner]` — CI/CD / DBA only):**
   - Executes idempotent T-SQL exported from `GET /api/v1/topology/script` (or runs once with `ProvisioningMode.AutoCreate`).
   - Permissions: `CREATE SCHEMA` (or pre-created `[sb]`), `CREATE TABLE`, `CREATE MESSAGE TYPE`, `CREATE CONTRACT`, `CREATE QUEUE`, `CREATE SERVICE`, `ALTER ON SCHEMA::[sb]`.
2. **Broker Service Runtime Role (`[sb_service_runtime]`):**
   - Used by `ServiceBroker.Net.Service` in production with `ProvisioningMode.ValidateOnly` or `ProvisioningMode.None`.
   - **Zero DDL permissions.**
   - Explicit granular grants generated automatically by `GET /api/v1/topology/script?grantRole=sb_service_runtime`:

```sql
-- Example least-privilege grants for ServiceBroker.Net.Service runtime role
-- 1. Metadata table DML in [sb] schema
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DialogPool]         TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[Subscriptions]      TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DelayedRetryState]  TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[ScheduledMessages]  TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TemporaryEndpoints] TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[RecurringSchedules] TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TSqlDialogPool]     TO [sb_service_runtime];
GRANT SELECT                         ON [sb].[SchemaVersions]     TO [sb_service_runtime];

-- 2. Receive permissions on managed queues
GRANT RECEIVE ON [sb].[q_broker_bus]     TO [sb_service_runtime];
GRANT RECEIVE ON [sb].[q_retry]          TO [sb_service_runtime];
GRANT RECEIVE ON [sb].[q_scheduler]      TO [sb_service_runtime];
GRANT RECEIVE ON [sb].[q_tsql_initiator] TO [sb_service_runtime];
GRANT RECEIVE ON [sb].[q_orders]         TO [sb_service_runtime];
GRANT RECEIVE, SELECT ON [sb].[q_orders_dlq] TO [sb_service_runtime]; -- required only if DLQ peek/replay enabled
GRANT RECEIVE ON [sb].[q_reply_svc0]     TO [sb_service_runtime]; -- pre-provisioned static reply queue (OQ-03)

-- 3. Send permissions on managed services
-- Note: Local endpoint existence checks combine sys.services with HAS_PERMS_BY_NAME(..., 'SERVICE', 'SEND'),
-- so ProvisioningMode.None works with strictly GRANT SEND ON SERVICE (without VIEW DEFINITION).
GRANT SEND ON SERVICE::[//servicebroker.net/services/broker/bus]            TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/broker/reply/svc0]     TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/system/retry]          TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/system/scheduler]      TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/system/tsql-initiator] TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/orders]                TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/orders/dlq]            TO [sb_service_runtime];

-- 4. Optional catalog visibility for ValidateOnly, HealthCheck & Monitoring WebUI
-- (Also lets diagnostics distinguish a missing service from missing SEND permission; server logs emit EventId 1032
-- with a permission hint while client-facing EndpointNotFoundException messages remain neutral.)
GRANT VIEW DEFINITION ON SCHEMA::[sb] TO [sb_service_runtime];
-- For live sys.transmission_queue / sys.conversation_endpoints metrics in WebUI & HealthCheck:
-- GRANT VIEW DATABASE STATE TO [sb_service_runtime]; (opt-in; diagnostics degrade gracefully if denied)
```

> **Static Reply Endpoint in Strict Least-Privilege Mode (`OQ-03`):** Configuring `SqlServerTransportOptions.ReplyEndpointName` per `ServiceBroker.Net.Service` replica (e.g., Kubernetes StatefulSet pod name) allows Request/Response with **zero runtime `CREATE QUEUE` / `CREATE SERVICE` permissions**.

---

## 3. Monitoring WebUI & Management API Security Boundary (`ADR-012`, Feature #06)

`ServiceBroker.Net.Service` protects its HTTP control plane (port `5000`: Management REST API `/api/v1/*`, OpenAPI `/openapi/v1.json`, and embedded Monitoring WebUI `/`) with **opt-in authentication and hierarchical RBAC** under **`ServiceBroker:Security:Management`**, while preserving `Anonymous` as the default for trusted internal networks. All Management authentication schemes use non-colliding prefixed names with **zero** global `DefaultScheme`, `DefaultChallengeScheme`, or `FallbackPolicy`, preserving independent `:5000`/`:5001` dual-port isolation (`NFR-021`).

### 3.1 Management Authentication Modes (`ServiceBroker:Security:Management:Mode`)

| Mode | Named Scheme(s) | Verification & Security Controls |
| :--- | :--- | :--- |
| **`Anonymous`** *(default)* | *(none)* | Open internal-network access for backward compatibility. Emits startup `Warning` **`EventId 6101`** (`AnonymousManagementAuthWarning`) outside `Development`. Deploy strictly inside a trusted private network/VPC/cluster. |
| **`ApiKey`** | `ServiceBrokerManagementApiKey` | Constant-time SHA-256 verification of the `X-Api-Key` header (`BrokerSecurityHeaders.ManagementApiKeyHeaderName`) against configured `Management.ApiKeys`. Missing, empty, duplicate, disabled, or invalid keys return `401 Unauthorized` RFC 7807 `ProblemDetails` without leaking secrets. |
| **`JwtBearer`** | `ServiceBrokerManagementJwtBearer` | Validates OAuth 2.0 / OIDC JWT signature, issuer, audience, and lifetime from `Authorization: Bearer <token>`. Emits startup `Warning` **`EventId 6102`** (`InsecureManagementAuthWarning`) outside `Development` if `RequireHttpsMetadata = false`. |
| **`OpenIdConnect`** | `ServiceBrokerManagementOidc` + `ServiceBrokerManagementCookie` | Authorization Code + PKCE (`ResponseType = code`, `UsePkce = true`, `MapInboundClaims = false`, `SaveTokens = false`) with hardened session cookie (see §3.3). Emits **`EventId 6102`** outside `Development` if `RequireHttpsMetadata = false`. |
| **`ForwardedHeaders`** | `ServiceBrokerManagementForwardedHeaders` | Fail-closed trusted reverse-proxy identity headers (`UserHeaderName`, default `X-Forwarded-User`; `RolesHeaderName`, default `X-Forwarded-Roles`; see §3.4). Emits **`EventId 6102`** outside `Development` if `RequireHttpsForwardedProto = false`. |

### 3.2 Hierarchical RBAC Policies, Payload-Inspection RBAC & Operational Overrides

Authorization policies attach explicitly to the active Management scheme (`ManagementAuthorizationPolicies`). Custom IdP role/scope names map via `ServiceBroker:Security:Management:Roles` (`ViewerRoles`, `OperatorRoles`, `AdminRoles`, `PayloadReaderRoles`).

| Policy / Tier | Constant | Default Roles | Permitted Endpoints |
| :--- | :--- | :--- | :--- |
| **Always Anonymous** | *(none)* | *(any)* | `GET /health/live`, `GET /health/ready`, `GET /` (static data-free SPA shell), `GET /api/v1/auth/me`, `GET /api/v1/auth/login`, `POST /api/v1/auth/logout` |
| **`Viewer`** | `ServiceBrokerManagementViewer` | `viewer`, `operator`, `admin` | `GET /api/v1/diagnostics/overview`, `GET /api/v1/subscriptions`, `GET /api/v1/topology/script`, `GET /api/v1/endpoints/{name}/dlq`, `GET /api/v1/scheduled`, `GET /openapi/v1.json` (including when SQL is unconfigured) |
| **`Operator`** | `ServiceBrokerManagementOperator` | `operator`, `admin` | All `Viewer` routes + `POST /api/v1/topology/validate`, `POST /api/v1/endpoints/{name}/dlq/replay`, `DELETE /api/v1/endpoints/{name}/dlq`, `DELETE /api/v1/scheduled/{tokenId}`, `DELETE /api/v1/subscriptions` |
| **`Admin`** | `ServiceBrokerManagementAdmin` | `admin` | All `Operator` routes + `POST /api/v1/admin/cleanup-dialogs` |
| **`PayloadReader`** *(overlay)* | *(checked per-route)* | `payload-reader`, `payloadreader`, `admin` | Unredacted payloads and sensitive headers on `GET /api/v1/endpoints/{name}/dlq` and `GET /api/v1/scheduled` (and `PayloadInspectionEnabled = true` on overview) **only** when `ManagementOptions.EnablePayloadInspection = true` |

**Defense-in-Depth Precedence (`NFR-011`):**
- **Metadata-Only Default:** When `ManagementOptions.EnablePayloadInspection = false`, raw payload bodies (`payload`, `rawBodyBase64`) and sensitive headers are redacted for **all** roles including `Admin` and `PayloadReader`. When `EnablePayloadInspection = true` in authenticated modes, regular `Viewer`/`Operator` callers still receive redacted responses unless granted `Admin` or `PayloadReader` (in `Anonymous` mode, `EnablePayloadInspection = true` applies to all callers).
- **Read-Only Mode Override:** `ManagementOptions.ReadOnlyMode = true` rejects all mutating Management API actions (DLQ replay, DLQ purge, scheduled cancellation, subscription deletion, dialog cleanup) with `403 Forbidden` even for `Operator` and `Admin`, while keeping `POST /api/v1/topology/validate` permitted.
- **Gated Dialog Cleanup:** `POST /api/v1/admin/cleanup-dialogs` requires `Admin` role **and** `ManagementOptions.AllowAdministrativeDialogCleanup = true` plus explicit double-confirmation (`confirmForce = true`, `olderThanMinutes > 0`).
- **Capability Discovery:** `GET /api/v1/auth/me` always returns `200 OK` `ManagementAuthMeDto` with `Cache-Control: no-store` and effective `ManagementCapabilitiesDto` flags after combining authentication, RBAC roles, and operational overrides—never exposing API keys, hashes, JWTs, cookies, or configuration secrets.

### 3.3 OpenID Connect (Authorization Code + PKCE), Cookie Hardening & CSRF Protection

1. **Interactive Login & Logout:**
   - `GET /api/v1/auth/login?returnUrl=...` challenges `ServiceBrokerManagementOidc` using Authorization Code + PKCE (`UsePkce = true`, `SaveTokens = false`). `SanitizeReturnUrl` rejects open redirects (must begin with `/`, second character must not be `/` or `\`, no control characters).
   - `POST /api/v1/auth/logout` clears `ServiceBrokerManagementCookie` and logs `EventId 6108` (`ManagementSessionSignedOut`).
2. **Hardened Session Cookie (`ServiceBrokerManagementCookie`):**
   - `Cookie.Name` defaults to `.ServiceBroker.Management`, `HttpOnly = true`, `SameSite = SameSiteMode.Strict`, `Path = "/"`, `IsEssential = true`, `SecurePolicy = Always` when `RequireHttpsMetadata = true` (`SameAsRequest` otherwise), `ExpireTimeSpan = 08:00:00`, `SlidingExpiration = true`.
   - `OnRedirectToLogin` and `OnRedirectToAccessDenied` return RFC 7807 JSON **`401`/`403` `ProblemDetails`** instead of `302` HTML redirects.
   - Remote OIDC failures redirect to `/?authError=oidc_failed` and emit `EventId 6104` without logging secrets or failure details.
3. **CSRF Protection (`ManagementCsrfProtectionFilter`):**
   - Activates on all cookie-authenticated mutating requests (`POST`, `PUT`, `PATCH`, `DELETE`), including `POST /api/v1/auth/logout` when the OIDC session cookie is present.
   - Rejects requests with `403 Forbidden` `ProblemDetails`, audit `EventId 6107` (`ManagementCsrfRejected`), and `servicebroker.authz.denied` metric if:
     - `Sec-Fetch-Site` is present and duplicate or not `same-origin`/`none`;
     - `Origin` is present and duplicate or does not match the request scheme, host, and effective port;
     - `X-Requested-With` is missing, duplicate, or not exactly `ServiceBrokerWebUi`.

### 3.4 Fail-Closed `ForwardedHeaders` Trusted Proxy Mode

- **Startup Validation (`BrokerSecurityOptionsValidator`):** Fails startup if both `TrustedProxies` and `TrustedNetworks` are empty, if any entry is an invalid IP/CIDR, or if any CIDR uses a catch-all prefix (`0.0.0.0/0` or `::/0`). `TrustForwardLimit` is bounded to `[1, 10]` (default `1`).
- **Raw TCP Peer Verification:** `UseServiceBrokerManagementSecurity()` captures the raw TCP peer `HttpContext.Connection.RemoteIpAddress` into `HttpContext.Items` **before** ASP.NET Core `UseForwardedHeaders` runs (configured with `KnownProxies.Clear()`, `.NET 10` `KnownIPNetworks.Clear()`, and only configured trusted entries).
- **Anti-Spoofing & Header Hygiene:** `ManagementForwardedHeadersAuthenticationHandler` checks the captured raw peer IP via `TrustedProxyMatcher` (normalizing IPv4-mapped IPv6 addresses) before reading identity headers. Untrusted peers, missing HTTPS `X-Forwarded-Proto` (when `RequireHttpsForwardedProto = true`), missing/empty/duplicate `UserHeaderName`, or control characters (`\r`, `\n`, `\0`) in user or role headers fail authentication with `401 Unauthorized`.

### 3.5 Strict Script-Hash CSP, SPA Token Hygiene & Audit Telemetry

- **Security Headers (`MonitoringWebUiEndpoints`):** `GET /` serves the embedded data-free `monitoring.html` shell with `Cache-Control: no-store`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, and a startup-computed UTF-8 SHA-256 script-hash CSP:
  `default-src 'self'; script-src 'self' 'sha256-<base64>'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'`
- **No Inline Script Handlers & Token Storage:** `script-src` excludes `'unsafe-inline'`, there are zero external scripts or inline `onclick`/`onchange` attributes, and the SPA stores entered API keys / JWT bearer tokens strictly in **`sessionStorage`** (never URL query strings, `localStorage`, or `document.cookie`).
- **Structured Audit Logging & Bounded Metrics:** `ServiceBrokerLogEventIds` `6101` (`AnonymousManagementAuthWarning`), `6102` (`InsecureManagementAuthWarning`), `6103` (`ManagementAuthenticationSucceeded`), `6104` (`ManagementAuthenticationFailed`), `6105` (`ManagementAuthorizationDenied`), `6106` (`ManagementAuditOperationExecuted` — principal, scheme, action, sanitized target, status code; zero payloads/headers/secrets), `6107` (`ManagementCsrfRejected`), and `6108` (`ManagementSessionSignedOut`), paired with bounded-cardinality OTel counters `servicebroker.auth.attempts` and `servicebroker.authz.denied`.

---

## 4. Network & Transport Security

### 4.1 Client ↔ Service gRPC Transport
- Supports **TLS 1.3 / HTTPS** (`https://servicebroker-service:5001`) and optional **mutual TLS (mTLS)** via standard ASP.NET Core Kestrel and `GrpcChannelOptions` certificates for production clusters.
- Supports cleartext HTTP/2 (`h2c`, `http://servicebroker-service:5001`) for local development and service-mesh-encrypted (Istio/Linkerd) internal cluster traffic.

### 4.2 Service ↔ SQL Server Transport (`Microsoft.Data.SqlClient`)
- `Microsoft.Data.SqlClient` v6+ defaults to `Encrypt=Mandatory` (`Encrypt=True`). `ServiceBroker.Net.Service` MUST NOT weaken or alter connection string TLS settings.
- Production deployments SHOULD use `Encrypt=Strict` (TLS 1.3 on SQL Server 2022+) or `Encrypt=Mandatory;TrustServerCertificate=False` with trusted CA certificates.

### 4.3 Same-Database vs. Cross-Instance Service Broker Dialog Security
- **Within the same SQL Server database/instance:** Default is `WITH ENCRYPTION = OFF` (same-instance messages never leave the SQL Server process; avoids unnecessary Database Master Key errors).
- **Cross-Database / Cross-Instance Topologies (Phase 12):** `ServiceBroker.Net.Service` exposes per-destination routing (`EnableDialogEncryption = true`, `RemoteBrokerInstanceGuid`) to emit `WITH ENCRYPTION = ON` and target remote broker GUIDs. SQL Server instance TCP `4022` endpoints, Database Master Keys, and certificate exchange remain DBA responsibilities.

---

## 5. Input, Identifier & Message Validation

### 5.1 SQL Injection Prevention (`NFR-010`)
- **Zero String Interpolation for Values:** All message bodies, handles, service URIs in `WHERE` clauses, timeouts, and timestamps MUST use strongly typed `SqlParameter` bindings.
- **Strict Identifier Allowlist:** Every schema, endpoint, queue, service, contract, and message type name—**including endpoint names received from `Client` via gRPC `RegisterEndpoint`, `Send`, or `ConsumeStream`**—MUST be validated against strict allowlist regexes (`SPEC-04`) and safely bracket-escaped (`]` -> `]]`) before any SQL construction.

### 5.2 Safe Deserialization & XML Parsing
- **`System.Text.Json` Hardening:** `MaxDepth = 64`, polymorphic `$type` discriminators disabled by default, `MaxMessageSizeBytes` (default `4 MiB`) enforced on both `Client` and `Service`.
- **Service Broker `Error` XML Parsing:** MUST use `XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null }` to eliminate XXE vulnerabilities.

### 5.3 Message Header Validation
- Limit total header count (default max `64`) and individual header value length (default max `4,096` chars) on send to prevent header-flooding bloat.

---

## 6. Sensitive Information & Credential Management

1. **No Payload Logging by Default (`NFR-011`):**
   - Logs on both `Client` and `Service` record metadata (`MessageId`, `MessageType`, `CorrelationId`, `Endpoint`, `DurationMs`) ONLY—never raw payloads unless opt-in `LogMessagePayloads = true` (logs startup Warning outside `Development`).
2. **Fault Sanitization:**
   - Dead-letter headers truncate `sb-fault-message` to `2,048` chars and omit `sb-fault-stacktrace` unless `IncludeStackTraceInDeadLetters = true`.
   - Request/Response faults omit stack traces unless `IncludeExceptionDetailsInFaults = true`.
3. **Payload Encryption Hook (Extensibility):**
   - Clients handling regulated PII/PCI data MAY wrap `IMessageSerializer` (or use `ISendFilter`/`IConsumeFilter`) to apply end-to-end envelope AES-GCM encryption with application-managed keys (so even `ServiceBroker.Net.Service` and SQL Server see only ciphertext payloads!).
4. **SQL Credential Hygiene:**
   - Connection strings supplied strictly via `IConfiguration` / environment variables / secret managers / Entra ID Managed Identity (`Authentication=Active Directory Default` or `Managed Identity`)—never hardcoded in Compose files, topology definitions, or exported T-SQL scripts.
   - Any diagnostic log, exception, WebUI status view, or HealthCheck referencing SQL Server MUST extract only `DataSource` and `InitialCatalog` via `SqlConnectionStringBuilder`, never the raw connection string or password.

---

## 7. Non-Production Isolation for `ServiceBroker.Net.TestBench` (`NFR-022`)

- `ServiceBroker.Net.TestBench` connects directly to SQL Server with elevated test permissions and exposes fault-injection REST/MCP tools (`KILL <spid>`, `SET NEW_BROKER`, queue disablement, DB reset).
- **Mandatory Guardrails:**
  1. `ServiceBroker.Net.TestBench` MUST NEVER be referenced by or packaged inside `ServiceBroker.Net.Service`, `ServiceBroker.Net.Client`, or `ServiceBroker.Net.Abstractions`.
  2. All destructive REST endpoints and MCP tools MUST verify that the active database name starts with `TestBenchOptions.AllowedTestDatabasePrefix` (default `sb_test_`) unless `AllowDestructiveOperations = true` is explicitly configured—refusing execution against non-test databases with HTTP `403 Forbidden` / MCP error.
  3. Production Dockerfiles and deployment manifests MUST NOT include or expose `ServiceBroker.Net.TestBench`.
