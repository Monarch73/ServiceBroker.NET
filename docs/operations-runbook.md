# ServiceBroker.NET — DBA & Operations Runbook

This runbook covers production deployment, least-privilege SQL Server administration, network security boundaries for the unauthenticated Monitoring WebUI, observability, and incident response for **ServiceBroker.NET v2.0**.

---

## 1. Supported SQL Server Platforms (`NFR-016`)

| Platform | `EngineEdition` | Supported |
| :--- | :---: | :--- |
| SQL Server 2019 / 2022 / 2025 Standard & Developer | `2` / `3` | **Yes** (Windows & Linux) |
| SQL Server Express | `4` | **Yes** (dev/small workloads) |
| Azure SQL Managed Instance | `8` | **Yes** |
| Azure SQL Database (Single DB / Elastic Pool) | `5` | **No** (rejected at startup — lacks Service Broker) |

### One-Time Database Prerequisite
```sql
ALTER DATABASE [<YourDatabase>] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;
-- Verify:
SELECT name, is_broker_enabled, service_broker_guid FROM sys.databases WHERE name = N'<YourDatabase>';
```

---

## 2. Production Least-Privilege SQL Deployment (`NFR-009`, `NFR-020`)

In production, run `ServiceBroker.Net.Service` with `ProvisioningMode = ValidateOnly` (or `None`) using a dedicated runtime role (`[sb_service_runtime]`) that holds **zero DDL permissions** (`CREATE QUEUE`, `CREATE SERVICE`, `db_ddladmin`, `db_owner` are NOT required):

1. **Export deterministic, credential-free T-SQL from staging or CI:**
   ```bash
   curl -s "http://servicebroker-service:5000/api/v1/topology/script?grantRole=sb_service_runtime" | jq -r .script > deploy-topology.sql
   ```
2. **Execute `deploy-topology.sql` as DBA / CI provisioner** (idempotent — safe to run repeatedly).
3. **Configure static reply endpoint per replica (Kubernetes StatefulSet, `OQ-03`):**
   - Set `ServiceBroker__ReplyEndpointName` per pod (e.g., `svc0`, `svc1`) and include the corresponding static reply queue in the exported script so Request/Response runs with zero runtime DDL.
4. **Optional live DMV visibility:**
   - Grant `VIEW DATABASE STATE` to `[sb_service_runtime]` for live `sys.transmission_queue`, `sys.conversation_endpoints`, and partition queue-depth metrics in `/health/ready` and the WebUI. If omitted, health checks and diagnostics degrade gracefully without error.
5. **Connection pool sizing (`NFR-018`):**
   - Ensure `Max Pool Size` in `ConnectionStrings__ServiceBroker` is strictly larger than `MaxTotalSqlReceiveWorkers + 3` (recommended headroom `>= 30%`, e.g., `MaxTotalSqlReceiveWorkers = 64` -> `Max Pool Size = 128`). Never enable `MultipleActiveResultSets=True`.

---

## 3. Security Boundary for Unauthenticated Monitoring WebUI (`ADR-012`, `NFR-011`)

`ServiceBroker.Net.Service` binds two independent listeners by default:
- **Port `5000` (HTTP Control Plane):** Monitoring WebUI (`/`), Management REST API (`/api/v1/...`), OpenAPI (`/openapi/v1.json`), and Health Probes (`/health/live`, `/health/ready`).
- **Port `5001` (gRPC HTTP/2 Data Plane):** Client messaging transport (`servicebroker.v1.BrokerService`).

### Mandatory Production Hardening
1. **Restrict Port `5000` to Trusted Internal Networks:** Use Kubernetes `NetworkPolicy`, private VPC security groups, or an authenticating reverse proxy (OAuth2 Proxy / Entra ID / mTLS Ingress) before exposing port `5000` to operators.
2. **Keep Metadata-Only Default (`EnablePayloadInspection = false`):** Raw message bodies and corrupt Base64 payloads are redacted by default on both REST and WebUI.
3. **Optional Read-Only Monitoring:** Set `ServiceBroker__Management__ReadOnlyMode=true` to block DLQ replay/purge, subscription deletion, and admin cleanup while retaining live pipeline monitoring.
4. **Keep `ServiceBroker.Net.TestBench` Out of Production (`NFR-022`):** Never deploy `ServiceBroker.Net.TestBench` to production clusters or point it at production databases.

---

## 4. Health Probes & OpenTelemetry (`FR-040`, `FR-042`)

### Kubernetes Probes (`ServiceBroker.Net.Service`)
- **Liveness:** `GET http://<pod>:5000/health/live` (process alive; never touches SQL Server).
- **Readiness:** `GET http://<pod>:5000/health/ready` (verifies SQL connectivity, `is_broker_enabled = 1`, all queues `is_receive_enabled = 1`, `sys.transmission_queue` errors, and shuts down to `503` immediately on `SIGTERM`).

### OpenTelemetry Registration
- **Traces:** Subscribe to `ActivitySource` `"ServiceBroker.Net"` (conforms to OTel Messaging Semantic Conventions, `messaging.system = "mssql.service_broker"`, W3C `traceparent`/`tracestate` across gRPC & SQL).
- **Metrics:** Subscribe to `Meter` `"ServiceBroker.Net"` (`servicebroker.messages.*`, `servicebroker.message.process.duration`, `servicebroker.grpc.streams.active`, `servicebroker.sql.workers.active`, `servicebroker.queue.disabled`, `servicebroker.dialog.errors`).

---

## 5. Incident Response Procedures

### 5.1 Disabled Queue Alert (`EventId 5001` / SQL Error `9617` / `/health/ready = 503`)
SQL Server's native `POISON_MESSAGE_HANDLING (STATUS = ON)` disables a queue if 5 consecutive outer SQL rollbacks occur (typically only if `ServiceBroker.Net.Service` itself crashed 5 times on the same message before `PoisonMessageGuard` could quarantine at attempt 3).
1. Inspect the disabled queue via WebUI (`/`), `GET /api/v1/diagnostics/overview`, or SQL:
   ```sql
   SELECT name, is_receive_enabled FROM sys.service_queues WHERE is_receive_enabled = 0;
   ```
2. Inspect the head message in the queue or check `Service` logs for `EventId 5001` / `5002`.
3. Re-enable once resolved:
   ```sql
   ALTER QUEUE [sb].[q_<endpoint>] WITH STATUS = ON;
   ```
   `/health/ready` and SQL receive workers automatically recover within seconds.

### 5.2 Dead-Letter Queue Replay & Purge
1. Peek metadata safely: `GET /api/v1/endpoints/{name}/dlq?maxCount=50` (or via WebUI **Dead-Letter Queues** tab).
2. Fix the downstream bug / consumer configuration.
3. Replay valid messages atomically back to the primary endpoint:
   ```bash
   curl -X POST http://servicebroker-service:5000/api/v1/endpoints/orders/dlq/replay \
     -H "Content-Type: application/json" -d '{"maxCount": 50}'
   ```
   Corrupt non-JSON messages are preserved in the DLQ (`skippedUnparseableCount`) until explicitly purged (`DELETE /api/v1/endpoints/{name}/dlq` with `{"confirm": true, "maxCount": 100}`).

### 5.3 Database Restore with `NEW_BROKER`
When restoring a production database into staging using `ALTER DATABASE [<Db>] SET NEW_BROKER WITH ROLLBACK IMMEDIATE`, `ServiceBroker.Net.Service` automatically detects the changed `service_broker_guid`, purges stale rows from `[sb].[DialogPool]`, and opens fresh pooled dialogs without manual intervention.

### 5.4 Orphaned Dialog Cleanup (Rare Emergency Only, `ADR-003`, `ADR-012`)
Automated runtime code **never** executes `END CONVERSATION WITH CLEANUP`. For rare emergency cleanup of leaked dialogs from decommissioned remote services:
1. Temporarily set `ServiceBroker__Management__AllowAdministrativeDialogCleanup=true`.
2. Invoke `POST /api/v1/admin/cleanup-dialogs` with explicit double confirmation:
   ```json
   { "confirmForce": true, "olderThanMinutes": 60, "maxDialogs": 100 }
   ```
3. Reset `AllowAdministrativeDialogCleanup=false` after cleanup.
