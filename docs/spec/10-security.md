# 10 - Security

**Document ID:** `SPEC-10`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** SQL Server least-privilege permissions, Service Broker endpoint & dialog security, message/XML validation, SQL injection prevention, sensitive data handling, and credential management.

---

## 1. Threat Model Summary

ServiceBroker.NET operates inside a trusted SQL Server database boundary (and optionally across SQL Server instances via Service Broker routes/endpoints). Key threats addressed by this specification:

1. **Over-Privileged Application Logins:** Running production apps as `db_owner` or `db_ddladmin` solely to auto-create queues.
2. **SQL Injection via Dynamic Topology Names:** Untrusted or malformed schema, endpoint, or service names injected into DDL or `RECEIVE`/`SEND` T-SQL.
3. **Unauthorized Queue Access / Spoofing:** A compromised microservice reading another service's queue or forging messages to restricted services.
4. **XML External Entity (XXE) Injection:** Malicious or unexpected XML payloads in Service Broker `Error` system messages.
5. **Credential & PII Leakage:** SQL passwords, bearer tokens, or sensitive message payloads (PII, payment data) leaking into logs, traces, health checks, or cross-service fault responses.
6. **Unencrypted Cross-Instance Traffic:** Plaintext network transmission when Service Broker communicates across SQL Server instances.

---

## 2. Least-Privilege SQL Server Permissions

ServiceBroker.NET enforces strict separation between **Deployment/Provisioning Principals** and **Runtime Application Principals** (`NFR-009`).

### 2.1 Recommended Two-Role Architecture

1. **Provisioner Role (`[sb_provisioner]` — CI/CD / DBA only):**
   - Executes `servicebroker-cli script` output or runs once with `ProvisioningMode.AutoCreate`.
   - Permissions: `CREATE SCHEMA`, `CREATE TABLE`, `CREATE MESSAGE TYPE`, `CREATE CONTRACT`, `CREATE QUEUE`, `CREATE SERVICE`, `ALTER ON SCHEMA::[sb]`.
2. **Runtime Application Role (per microservice, e.g., `[sb_orders_app]`):**
   - Runs with `ProvisioningMode.ValidateOnly` or `ProvisioningMode.None`.
   - **Zero DDL permissions.**
   - Explicit granular grants generated automatically by `servicebroker-cli script --grant-role sb_orders_app`:

```sql
-- Example least-privilege grants for the "orders" microservice
-- 1. Metadata table DML in [sb] schema
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DialogPool]        TO [sb_orders_app];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[Subscriptions]     TO [sb_orders_app];
GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DelayedRetryState] TO [sb_orders_app];
GRANT SELECT                         ON [sb].[SchemaVersions]    TO [sb_orders_app];

-- 2. Receive permissions ONLY on queues owned by this service
GRANT RECEIVE ON [sb].[q_orders]            TO [sb_orders_app];
GRANT RECEIVE ON [sb].[q_orders_bus]        TO [sb_orders_app];
GRANT RECEIVE ON [sb].[q_retry]             TO [sb_orders_app]; -- if delayed retries enabled
-- Note: Do NOT grant RECEIVE on [sb].[q_orders_dlq] to regular app runtime unless app consumes DLQ

-- 3. Send permissions ONLY on target services this app is authorized to message
GRANT SEND ON SERVICE::[//servicebroker.net/services/orders/dlq]     TO [sb_orders_app];
GRANT SEND ON SERVICE::[//servicebroker.net/services/system/retry]   TO [sb_orders_app];
GRANT SEND ON SERVICE::[//servicebroker.net/services/billing]        TO [sb_orders_app];
GRANT SEND ON SERVICE::[//servicebroker.net/services/inventory]      TO [sb_orders_app];

-- 4. Optional catalog visibility for ValidateOnly & HealthCheck
GRANT VIEW DEFINITION ON SCHEMA::[sb] TO [sb_orders_app];
-- For health check inspecting sys.transmission_queue / sys.conversation_endpoints:
-- GRANT VIEW DATABASE STATE TO [sb_orders_app]; (opt-in; health check degrades gracefully if denied)
```

> **Note on Request/Response in Strict Least-Privilege Mode:** Creating dynamic per-instance reply queues (`q_reply_{instanceId}`) requires `CREATE QUEUE` and `CREATE SERVICE`. In strict least-privilege production deployments, applications SHOULD configure a pre-provisioned static `ReplyEndpointName` (e.g., per pod ordinal / StatefulSet identity or dedicated app reply service) provisioned by the DBA script so the runtime role needs zero `CREATE` privileges.

---

## 3. Transport & Dialog Security

### 3.1 Application-to-SQL-Server Transport (`Microsoft.Data.SqlClient`)
- `Microsoft.Data.SqlClient` v6+ defaults to `Encrypt=Mandatory` (`Encrypt=True`). ServiceBroker.NET MUST NOT weaken or alter connection string TLS settings.
- Production deployments SHOULD use `Encrypt=Strict` (TLS 1.3 on SQL Server 2022+) or `Encrypt=Mandatory;TrustServerCertificate=False` with properly trusted CA certificates.

### 3.2 Same-Database vs. Cross-Instance Dialog Security
Per official Microsoft SQL Server Service Broker documentation:
- **Within the same SQL Server database/instance:** Messages never leave the SQL Server process; Service Broker never encrypts same-instance dialogs even when `ENCRYPTION = ON` is specified.
  - Default in ServiceBroker.NET for local same-database dialogs: **`WITH ENCRYPTION = OFF`**, avoiding unnecessary `Database Master Key` errors when communicating strictly inside one database.
- **Cross-Database / Cross-Instance Topologies (Phase 12):**
  - Service Broker provides two independent security layers:
    1. **Transport Security (Service Broker Endpoint on TCP port `4022`):** Authenticates SQL Server instances via Windows Kerberos or X.509 certificates and encrypts instance-to-instance TCP streams (`CREATE ENDPOINT [ServiceBrokerEndpoint] STATE = STARTED AS TCP (LISTENER_PORT = 4022) FOR SERVICE_BROKER (AUTHENTICATION = CERTIFICATE [BrokerCert], ENCRYPTION = REQUIRED ALGORITHM AES)`).
    2. **Dialog Security (`ENCRYPTION = ON` + `REMOTE SERVICE BINDING` + Certificates):** End-to-end encryption and authentication between initiating and target database services across untrusted hops.
  - ServiceBroker.NET exposes per-destination routing configuration (`EnableDialogEncryption = true`, `RemoteBrokerInstanceGuid`) to emit `WITH ENCRYPTION = ON` and target remote broker GUIDs. Provisioning SQL Server instance endpoints (`CREATE ENDPOINT`), Database Master Keys, and certificate exchange remains a DBA/infrastructure responsibility documented in the operational guide (never automated blindly by runtime app code).

---

## 4. Input, Identifier & Message Validation

### 4.1 SQL Injection Prevention (`NFR-010`)
- **Zero String Interpolation for Values:** All message bodies, handles, service URIs in `WHERE` clauses, timeouts, and timestamps MUST be passed via strongly typed `SqlParameter` (`SqlDbType.VarBinary`, `SqlDbType.UniqueIdentifier`, `SqlDbType.NVarChar`, `SqlDbType.Int`).
- **Strict Identifier Allowlist:** Because T-SQL does not allow parameters for object names in `CREATE QUEUE`, `RECEIVE FROM`, or `SEND ON CONVERSATION MESSAGE TYPE`, every schema, queue, service, contract, and message type name is validated at configuration time against strict regexes (see [04 - Service Broker Integration](04-service-broker.md#21-identifier-validation-rules)) and safely bracket-escaped (`]` -> `]]`).

### 4.2 Safe Deserialization & XML Parsing
- **`System.Text.Json` Hardening:**
  - `MaxDepth = 64` (prevents deeply nested JSON stack-exhaustion DoS).
  - Polymorphic type discriminators disabled by default (prevents arbitrary type instantiation attacks).
  - `MaxMessageSizeBytes` enforced (default `4 MiB`) before deserialization.
- **Service Broker `Error` XML Parsing:**
  - Must use `XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null }` to eliminate XXE vulnerabilities.

### 4.3 Message Header Validation
- Limit total header count (default max `64` headers) and individual header value length (default max `4,096` chars) on send to prevent header-flooding bloat.

---

## 5. Sensitive Information Handling

1. **No Payload Logging by Default (`NFR-011`):**
   - Framework logs record metadata (`MessageId`, `MessageType`, `CorrelationId`, `Endpoint`, `DurationMs`) ONLY—never raw `message_body` or serialized `Message` objects.
   - An explicit opt-in flag (`DiagnosticOptions.LogMessagePayloads = false`) exists strictly for local troubleshooting and logs a startup `Warning` if enabled outside `Development`.
2. **Fault & Exception Sanitization:**
   - Dead-letter headers truncate `sb-fault-message` to `2,048` chars and omit `sb-fault-stacktrace` by default unless `DeadLetterOptions.IncludeStackTrace = true`.
   - Request/Response fault messages omit stack traces and inner exception chains by default (`IncludeExceptionDetailsInFaults = false`).
3. **Payload Encryption Hook (Extensibility):**
   - Applications handling regulated PII/PCI data in queues MAY wrap `IMessageSerializer` (or use an `ISendFilter`/`IConsumeFilter` envelope encryptor) to apply envelope-level AES-GCM encryption with application-managed keys (e.g., Azure Key Vault / AWS KMS), complementing SQL Server Transparent Data Encryption (TDE) at rest.

---

## 6. Credential Management

- **No Hardcoded Secrets:** Connection strings MUST be supplied via `IConfiguration` / environment variables / secret managers—never stored in topology definitions or CLI scripts.
- **Passwordless / Managed Identity Support:** `SqlServerTransportOptions` MUST support configuring a custom `Func<CancellationToken, ValueTask<SqlConnection>>` or `SqlConnection.AccessToken` / `Microsoft.Data.SqlClient` `Authentication=Active Directory Default` / `Active Directory Managed Identity` for Azure SQL Managed Instance and Windows Integrated Security (`Integrated Security=True`) for on-premises SQL Server.
- **Connection String Redaction:** Any diagnostic exception or startup log referencing database target MUST extract only `DataSource` and `InitialCatalog` via `SqlConnectionStringBuilder`, never logging the raw connection string.
