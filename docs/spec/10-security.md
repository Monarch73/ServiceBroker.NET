# 10 - Security

**Document ID:** `SPEC-10`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Client zero-SQL-credential boundary, least-privilege SQL Server permissions for `ServiceBroker.Net.Service`, Client↔Service gRPC transport security, unauthenticated Monitoring WebUI & Management API threat model, SQL injection/XXE prevention, sensitive data redaction, credential management, and TestBench isolation.

---

## 1. Threat Model Summary

ServiceBroker.NET v2.0 enforces clean security boundaries across four zones—**Client Applications**, **`ServiceBroker.Net.Service`**, **Microsoft SQL Server**, and non-production **`ServiceBroker.Net.TestBench`**:

1. **Over-Privileged Microservices / Credential Sprawl:** Eliminated for clients by `ADR-011`—`ServiceBroker.Net.Client` apps hold **zero SQL Server credentials** and need zero SQL network connectivity. Only `ServiceBroker.Net.Service` authenticates to SQL Server.
2. **Over-Privileged Broker Runtime Login:** Running `ServiceBroker.Net.Service` in production as `db_owner` or `db_ddladmin` solely to auto-create queues (mitigated by `ProvisioningMode.ValidateOnly` / `None` + Management API offline script export, `NFR-009`).
3. **Unauthenticated WebUI / Management API Exposure (`ADR-012`):** Because the Monitoring WebUI & Management REST API intentionally require **no authentication**, exposing port `5000` to an untrusted/public network would leak pipeline topology metadata or allow unauthorized DLQ replay/purge (mitigated by strict internal-network deployment boundary, independent HTTP vs. gRPC port binding, optional `ReadOnlyMode`, metadata-only default, and gated `AllowAdministrativeDialogCleanup`).
4. **SQL Injection via Dynamic Topology Names:** Malicious or malformed schema, endpoint, or service names injected via client `RegisterEndpoint` or configuration into DDL or `SEND`/`RECEIVE` T-SQL (`NFR-010`).
5. **XML External Entity (XXE) Injection:** Malicious or unexpected XML payloads in Service Broker `Error` system messages.
6. **Credential & PII Leakage:** SQL passwords, bearer tokens, or sensitive message payloads (PII, payment data) leaking into logs, traces, health checks, cross-service fault responses, or the unauthenticated Monitoring WebUI (`NFR-011`).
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
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DialogPool]        TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[Subscriptions]     TO [sb_service_runtime];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DelayedRetryState] TO [sb_service_runtime];
GRANT SELECT                         ON [sb].[SchemaVersions]    TO [sb_service_runtime];

-- 2. Receive permissions on managed queues
GRANT RECEIVE ON [sb].[q_broker_bus]     TO [sb_service_runtime];
GRANT RECEIVE ON [sb].[q_retry]          TO [sb_service_runtime];
GRANT RECEIVE ON [sb].[q_orders]         TO [sb_service_runtime];
GRANT RECEIVE ON [sb].[q_orders_dlq]     TO [sb_service_runtime]; -- required only if DLQ peek/replay enabled
GRANT RECEIVE ON [sb].[q_reply_svc0]     TO [sb_service_runtime]; -- pre-provisioned static reply queue (OQ-03)

-- 3. Send permissions on managed services
GRANT SEND ON SERVICE::[//servicebroker.net/services/orders]          TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/orders/dlq]      TO [sb_service_runtime];
GRANT SEND ON SERVICE::[//servicebroker.net/services/system/retry]    TO [sb_service_runtime];

-- 4. Optional catalog visibility for ValidateOnly, HealthCheck & Monitoring WebUI
GRANT VIEW DEFINITION ON SCHEMA::[sb] TO [sb_service_runtime];
-- For live sys.transmission_queue / sys.conversation_endpoints metrics in WebUI & HealthCheck:
-- GRANT VIEW DATABASE STATE TO [sb_service_runtime]; (opt-in; diagnostics degrade gracefully if denied)
```

> **Static Reply Endpoint in Strict Least-Privilege Mode (`OQ-03`):** Configuring `SqlServerTransportOptions.ReplyEndpointName` per `ServiceBroker.Net.Service` replica (e.g., Kubernetes StatefulSet pod name) allows Request/Response with **zero runtime `CREATE QUEUE` / `CREATE SERVICE` permissions**.

---

## 3. Unauthenticated Monitoring WebUI & Management API Security Boundary (`ADR-012`)

`ServiceBroker.Net.Service` intentionally serves its Pipeline Monitoring WebUI (`/`) and Management REST API (`/api/v1/...`) **without built-in authentication**:

1. **Mandatory Internal Network Isolation:**
   - The HTTP control-plane listener (default port `5000`) MUST be restricted to trusted internal networks (private Kubernetes cluster network, internal VPC/VPN, or localhost).
   - If exposed outside a trusted network, operators MUST place an authenticating reverse proxy / ingress controller (OAuth2 Proxy, Entra ID, mTLS ingress) in front of it.
   - `ServiceBroker.Net.Service` supports binding the HTTP WebUI/Management listener and the gRPC Client listener on **separate ports** (`5000` HTTP, `5001` gRPC) so Kubernetes NetworkPolicies / firewalls can govern them independently (`NFR-021`).
2. **Metadata-Only Default (`NFR-011`):**
   - Both the WebUI and Management API return **metadata only by default** (queue depths, endpoint names, URN message types, correlation IDs, fault types/sanitized messages).
   - Raw payload bodies (`payload`, `rawBodyBase64`) are redacted unless `ManagementOptions.EnablePayloadInspection = true` is explicitly configured (emitting a startup `Warning` outside `Development`).
3. **Optional Read-Only & Gated Destructive Controls:**
   - Setting `ManagementOptions.ReadOnlyMode = true` disables all mutating Management API / WebUI actions (DLQ replay/purge, subscription deletion) while keeping full live pipeline monitoring active.
   - Administrative `END CONVERSATION WITH CLEANUP` (`POST /api/v1/admin/cleanup-dialogs`) is disabled by default (`ManagementOptions.AllowAdministrativeDialogCleanup = false`) and requires explicit double-confirmation (`confirmForce = true`, `olderThanMinutes > 0`).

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
