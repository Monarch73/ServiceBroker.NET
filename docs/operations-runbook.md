# ServiceBroker.NET — DBA & Operations Runbook

This runbook covers production deployment, least-privilege SQL Server administration, network security boundaries for the unauthenticated Monitoring WebUI, observability, and incident response for **ServiceBroker.NET v2.5** (Schema v6).

---

## 1. Supported SQL Server Platforms (`NFR-016`)

| Platform | `EngineEdition` | Version / Compatibility Requirement | Supported |
| :--- | :---: | :--- | :--- |
| SQL Server 2022 / 2025 Standard & Developer | `2` / `3` | `ProductMajorVersion >= 16`, `COMPATIBILITY_LEVEL >= 160` | **Yes** (Windows & Linux) |
| SQL Server 2022 / 2025 Express | `4` | `ProductMajorVersion >= 16`, `COMPATIBILITY_LEVEL >= 160` | **Yes** (dev/small workloads) |
| Azure SQL Managed Instance | `8` | `COMPATIBILITY_LEVEL >= 160` *(exempt from `ProductMajorVersion >= 16` check — reports cloud V12 `12`)* | **Yes** |
| Pre-SQL Server 2022 releases | `2` / `3` / `4` | `ProductMajorVersion < 16` | **No** (dropped in v2.4 — rejected at startup) |
| Azure SQL Database (Single DB / Elastic Pool) | `5` | N/A | **No** (rejected at startup — lacks Service Broker) |

> **Compatibility Level Gate:** Databases running on SQL Server 2022+, 2025, or Azure SQL Managed Instance with `COMPATIBILITY_LEVEL < 160` fail fast at startup with `ServiceBrokerUnsupportedEngineException`. Remediate via `ALTER DATABASE [<YourDatabase>] SET COMPATIBILITY_LEVEL = 160;`.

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

### gRPC ACLs for Automatic `Fault<T>` Publishing (`ImplicitFaultPublishForConsumers`)

When `ServiceBroker:Security:Grpc:Mode != None`, `ServiceBroker:Security:Grpc:ImplicitFaultPublishForConsumers` controls how `ServiceBroker.Net.Service` authorizes `Fault<T>` events attached to `DeliveryNack.fault_publishes = 11`:

- **`ImplicitFaultPublishForConsumers = true` (default):** Any consumer principal holding `AllowConsume` on an endpoint may emit **validated** `Fault<T>` events derived strictly from a dead-lettered delivery on that endpoint. Layer 1 validation still enforces `sb-message-kind = "fault"`, non-fault original envelope, size bounds, and exact derived fault URNs (`urn:fault:{innerUrn}` + `urn:message:servicebroker.net:fault:v1`) before savepoint rollback.
- **`ImplicitFaultPublishForConsumers = false` (strict explicit ACLs):** Every consumer principal that enables `PublishFaults = true` must be granted explicit `AllowPublish` rules covering **both** the derived fault URN pattern (`urn:fault:*` or scoped `urn:fault:urn:message:orders:*`) **and** the catch-all base URN (`urn:message:servicebroker.net:fault:v1`). Denials terminate the stream with `PermissionDenied` and roll back cleanly with zero poison strike.

```json
{
  "ServiceBroker": {
    "Security": {
      "Grpc": {
        "Mode": "JwtBearer",
        "ImplicitFaultPublishForConsumers": false,
        "Policies": [
          {
            "Principal": "orders-worker",
            "AllowConsume": ["orders"],
            "AllowPublish": [
              "urn:fault:urn:message:orders:*",
              "urn:message:servicebroker.net:fault:v1"
            ]
          },
          {
            "Principal": "fault-alerts-worker",
            "AllowConsume": ["fault-alerts"]
          }
        ]
      }
    }
  }
}
```

---

## 4. Health Probes & OpenTelemetry (`FR-040`, `FR-042`)

### Kubernetes Probes (`ServiceBroker.Net.Service`)
- **Liveness:** `GET http://<pod>:5000/health/live` (process alive; never touches SQL Server).
- **Readiness:** `GET http://<pod>:5000/health/ready` (stays `503 Unhealthy` until topology initialization and any static `ReplyEndpointName` attachment finish; then verifies SQL connectivity, `is_broker_enabled = 1`, all queues `is_receive_enabled = 1`, `sys.transmission_queue` errors, and shuts down to `503` immediately on `SIGTERM`).
- **Startup SQL Server resilience:** If SQL Server is unreachable at startup, `ServiceBroker.Net.Service` keeps Kestrel running (`/health/live` = `200 OK`, `/health/ready` = `503 Unhealthy`), attaches static `ReplyEndpointName` in the background, fails client gRPC calls fast with a neutral `Unavailable` status (full redacted SQL details logged only server-side under `EventId 1029`), logs one Warning (`EventId 1026`, no stack trace) and one Information (`EventId 1027`) upon recovery, preserves the exact connection string (so ADO.NET pool identity is unchanged) while calling `SqlConnection.ClearPool` on transient/ambiguous-login/TLS `OpenAsync` failures to bypass SqlClient's 5–60 s Pool Blocking Period, caps startup backoff at 5 seconds and wakes waiting workers when topology initializes, retries cross-platform connection/Class-20 errors indefinitely, retries ambiguous login/open-database (`4060`, `4064`, `18456`) and TLS/certificate errors (`-2146893019`, `-2146893022`, `-2146893016`, etc.) up to `ServiceBroker__SqlStartupLoginRetryTimeout` (default `00:01:00`), and fails immediately on permanent configuration, topology, schema, engine, or permission errors.

### OpenTelemetry Registration
- **Traces:** Subscribe to `ActivitySource` `"ServiceBroker.Net"` (conforms to OTel Messaging Semantic Conventions, `messaging.system = "mssql.service_broker"`, W3C `traceparent`/`tracestate` across gRPC & SQL).
- **Metrics:** Subscribe to `Meter` `"ServiceBroker.Net"` (`servicebroker.messages.*`, `servicebroker.message.process.duration`, `servicebroker.grpc.streams.active`, `servicebroker.sql.workers.active`, `servicebroker.queue.disabled`, `servicebroker.dialog.errors`, `servicebroker.faults.published`, `servicebroker.observers.errors`).
  - `servicebroker.faults.published` (unit `{fault}`): Counter of published `Fault<T>` events tagged by `messaging.destination.name` and `servicebroker.component` (`client` or `service`).
  - `servicebroker.observers.errors` (unit `{error}`): Counter of isolated lifecycle observer exceptions tagged by bounded `servicebroker.observer.kind` (`bus`, `receive`, `consume`, `send`, or `publish`).

### Fault Publishing & Lifecycle Observer Log Event IDs

| Component | EventId | Name | Level | Meaning / Action |
| :--- | :---: | :--- | :--- | :--- |
| Service | `3004` | `FaultEventPublished` | `Information` | `Fault<T>` event(s) published atomically with dead-letter settlement. |
| Service | `3005` | `FaultPublishValidationRejected` | `Warning` | `DeliveryNack.fault_publishes` failed pre-savepoint validation (size, non-fault envelope, `sb-message-kind`, or derived URN mismatch); rolled back cleanly with zero DLQ write or poison strike. Investigate misbehaving/compromised client or mismatched contract versions. |
| Client | `6001` | `FaultEventPublished` | `Information` | `Fault<T>` event(s) attached to a dead-letter `DeliveryNack` settlement. |
| Client | `6002` | `FaultEventBuildFailed` | `Warning` | Failed to build/serialize `Fault<T>` (e.g., payload exceeds `MaxMessageSizeBytes`); client fell back to DLQ-only settlement. |
| Client | `6003` | `FaultOfFaultSuppressed` | `Debug` | Suppressed `Fault<Fault<T>>` emission for a faulted fault message. |
| Client | `6004` | `ObserverCallbackFaulted` | `Warning` | A lifecycle observer threw an isolated, secret-scrubbed exception; check `servicebroker.observers.errors`. |

---

## 5. Incident Response Procedures

### 5.1 Disabled Queue Alert (`EventId 5001` / SQL Error `9617` / `/health/ready = 503`)
Endpoint queues (`[sb].[q_<endpoint>]`, durable and temporary) default to `POISON_MESSAGE_HANDLING (STATUS = OFF)` (`EnableNativePoisonMessageHandling = false`) so multi-replica deployments and concurrent workers do not aggregate rollbacks into an unintended queue-wide shutdown before `PoisonMessageGuard` quarantines a poison message or hanging consumer. Dead-letter queues (`[sb].[q_<endpoint>_dlq]`) and system queues (`[sb].[q_scheduler]`, `[sb].[q_retry]`, `[sb].[q_<broker>_bus]`, `[sb].[q_tsql_initiator]`, `[sb].[q_reply_*]`) keep `POISON_MESSAGE_HANDLING (STATUS = ON)`, and operators may explicitly set `EnableNativePoisonMessageHandling = true` on any endpoint queue.

When `POISON_MESSAGE_HANDLING (STATUS = ON)` is active, SQL Server disables a receive queue after 5 consecutive outer SQL rollbacks. Typical causes are:
- `ServiceBroker.Net.Service` crashed or restarted 5 consecutive times on the same message before `PoisonMessageGuard` could quarantine it at attempt 3.
- The outer SQL receive transaction became doomed (`XACT_STATE() = -1`) or lost its SQL connection 5 consecutive times (for example during a severe SQL outage, killed session, or sustained connection-pool exhaustion where even the receive or re-arm transaction cannot commit). When the outer transaction remains committable (`XACT_STATE() = 1`), `ScheduledMessageWorker` (`EventId 2019`) and `DelayedRetryWorker` (`EventId 2020`) roll back to a per-message savepoint and re-arm the native conversation timer with growing backoff, incurring zero outer rollbacks.
1. Inspect the disabled queue via WebUI (`/`), `GET /api/v1/diagnostics/overview`, or SQL:
   ```sql
   SELECT name, is_receive_enabled, is_poison_message_handling_enabled
   FROM sys.service_queues
   WHERE is_receive_enabled = 0;
   ```
2. Inspect the head message in the queue or check `Service` logs for `EventId 1022` / `2019` / `2020` / `4003` / `4011` / `5001` / `5002`.
3. Re-enable once resolved (for example `q_<endpoint>`, `q_scheduler`, or `q_retry`):
   ```sql
   ALTER QUEUE [sb].[<queue_name>] WITH STATUS = ON;
   ```
   `/health/ready` and SQL receive workers automatically recover within seconds.
4. **Upgrading existing endpoint queues:**
   - **`AutoCreate` mode:** `AutoCreate` does **not** run `ALTER QUEUE` inside its provisioning transaction (so rolling updates never hold `Sch-M` waits inside `sp_getapplock`). After commit, `QueuePoisonHandlingReconciler` alters each differing queue in its own autocommit command with `SET LOCK_TIMEOUT 500;` (always resetting `SET LOCK_TIMEOUT -1;`) without changing queue `STATUS`, within a ~2 s startup/registration budget. Queues that hit lock contention (`1222`/`1205`) or exceed the budget log Warning `EventId 1023` once with the manual SQL and retry in the background every 10 s via `QueuePoisonHandlingReconcilerWorker` (logging Information `EventId 1024` once updated). Non-lock failures (e.g., missing permissions) log Warning `EventId 1025` without stopping startup. If SQL connectivity is lost mid-`ALTER QUEUE` (including `KILL <spid>` error `596` or a closed connection), pending queues are preserved rather than dropped: startup/registration schedules a full background rescan, temporary renewals are deferred with `EventId 1023`, and background retries log Warning `EventId 4017` and Information `EventId 4018` upon recovery. **A queue that is never idle keeps its old setting until a quiet moment.**
   - **`ValidateOnly` / `None` modes:** `QueuePoisonHandlingReconcilerWorker` still runs in these modes strictly to retry deferred temporary-endpoint updates when `AllowTemporaryEndpointDdl = true` (it never inspects or alters durable queues). For durable queue mismatches, `ValidateOnly` logs Warning `EventId 1022` without failing startup or altering the queue. Because `ALTER QUEUE` waits for running consumers (`Sch-M`) and blocks new receives on that queue meanwhile, run the statement with `SET LOCK_TIMEOUT 5000;` and repeat it on SQL error `1222`:
     ```sql
     SET LOCK_TIMEOUT 5000;
     ALTER QUEUE [sb].[q_<endpoint>] WITH POISON_MESSAGE_HANDLING (STATUS = OFF);
     SET LOCK_TIMEOUT -1;
     ```
5. **Service-process crash-loop note:** Because `PoisonMessageGuard` counts are in-memory per replica, a message that crashes `ServiceBroker.Net.Service` itself repeatedly resets the in-memory counter on each restart; with `POISON_MESSAGE_HANDLING (STATUS = OFF)`, SQL Server will not auto-disable that endpoint queue. Monitor container/service restart loops (and opt into `EnableNativePoisonMessageHandling = true` on endpoints where halting the queue is preferred).

### 5.2 Dead-Letter Queue Replay, Purge & Custom Error Routing

Dead-letter scans are bounded by `ServiceBroker__Management__MaxDeadLetterScanCount` (default `5000`) and `ServiceBroker__Management__MaxDeadLetterScanBytes` (default `67108864`, `64 MiB`). Zero-match selective Replay and Purge calls short-circuit via a non-destructive pre-flight peek so they never execute `RECEIVE` or risk tripping SQL Server's `POISON_MESSAGE_HANDLING` threshold on `[sb].[q_{endpoint}_dlq]`.

1. **Filtered Peek (metadata redacted by default):**
   Use the WebUI **Dead-Letter Queues** tab filter bar or query `GET /api/v1/endpoints/{name}/dlq` with any combination of `maxCount`, `messageType`, `reason`, `originalEndpoint`, `newerThanUtc`, and `olderThanUtc` (combined with logical `AND`). Check `scannedCount` and `hasMore` to confirm whether the scan bound was reached:
   ```bash
   curl -G "http://servicebroker-service:5000/api/v1/endpoints/orders/dlq" \
     --data-urlencode "maxCount=50" \
     --data-urlencode "messageType=urn:message:orders:submit-order:v1" \
     --data-urlencode "reason=RetryExhausted" \
     --data-urlencode "originalEndpoint=orders" \
     --data-urlencode "newerThanUtc=2026-01-01T00:00:00Z" \
     --data-urlencode "olderThanUtc=2026-12-31T23:59:59Z"
   ```
2. **Fix the downstream bug / consumer configuration.**
3. **Selective Replay & `targetEndpoint` Override:**
   Replays run atomically inside a single SQL transaction, preserve non-matching and corrupt rows in original FIFO order, strip fault headers, reset `sb-redelivery-count = "0"`, and increment `sb-dlq-replay-count` (`1`, `2`, ...):
   - When replaying from a shared `DeadLetterEndpoint` queue with `targetEndpoint` omitted, each message automatically returns to its own `OriginalEndpoint` (falling back to the DLQ's own endpoint). Distinct target services are checked once during the single pre-flight scan before `RECEIVE`: entries whose target no longer exists remain untouched in the DLQ and are reported via `skippedMissingTargetCount` and `missingTargetEndpoints` (also shown in the WebUI replay notice), while healthy targets still replay. If all matching targets are missing, the call returns `404 Not Found` before opening `RECEIVE` so `[sb].[q_{endpoint}_dlq]` is never disabled by repeated rollbacks.
   - Provide `targetEndpoint` to override the destination for all matched messages (always verified against SQL `sys.services` even when listed in topology; returns `404 Not Found` if a configured endpoint was dropped in SQL or `400 Bad Request` if unknown in both topology and SQL):
   - If a permanent failure (`EndpointNotFoundException`, `MessageTooLargeException`, `MessageSerializationException`) occurs after `RECEIVE` (for example, replay headers pushing an entry past `MaxMessageSizeBytes` or a concurrent endpoint drop), Replay rolls back to savepoint `sb_dlq_replay`, requeues all received entries verbatim in FIFO order, commits cleanly without triggering `POISON_MESSAGE_HANDLING`, and returns `404` or `400`.
   ```bash
   # Selective replay back to OriginalEndpoint (or omit filters to replay oldest batch)
   curl -X POST "http://servicebroker-service:5000/api/v1/endpoints/shared-errors/dlq/replay" \
     -H "Content-Type: application/json" \
     -d '{
       "maxCount": 50,
       "messageType": "urn:message:orders:submit-order:v1",
       "reason": "RetryExhausted",
       "originalEndpoint": "orders"
     }'

   # Replay selected entries to an alternate target endpoint
   curl -X POST "http://servicebroker-service:5000/api/v1/endpoints/shared-errors/dlq/replay" \
     -H "Content-Type: application/json" \
     -d '{
       "maxCount": 50,
       "messageIds": ["11111111-1111-1111-1111-111111111111"],
       "targetEndpoint": "orders-retry"
     }'
   ```
   Corrupt non-JSON messages are preserved in the DLQ (`skippedUnparseableCount`) and are not replayed.
4. **Selective & Corrupt-Entry Purge:**
   Require `"confirm": true`. Use filters such as `"reason": "DeserializationFailed"`, explicit `"messageIds"`, or `"queueEntryKeys"` (`conversationHandle` + `messageSequenceNumber` from peek output) to remove corrupt/unparseable entries while preserving unrelated rows in FIFO order:
   ```bash
   # Purge all deserialization failures up to maxCount
   curl -X DELETE "http://servicebroker-service:5000/api/v1/endpoints/shared-errors/dlq" \
     -H "Content-Type: application/json" \
     -d '{
       "confirm": true,
       "maxCount": 100,
       "reason": "DeserializationFailed"
     }'

   # Purge specific corrupt entries using queueEntryKeys
   curl -X DELETE "http://servicebroker-service:5000/api/v1/endpoints/shared-errors/dlq" \
     -H "Content-Type: application/json" \
     -d '{
       "confirm": true,
       "maxCount": 100,
       "queueEntryKeys": [
         {
           "conversationHandle": "00000000-0000-0000-0000-000000000001",
           "messageSequenceNumber": 0
         }
       ]
     }'
   ```
   In the WebUI **Dead-Letter Queues** tab, select rows with the checkboxes (or **Select All**) and use **Replay Selected** (with optional **Target endpoint** input) or **Purge Selected** (which automatically sends `queueEntryKeys` for corrupt rows).
5. **Custom `DeadLetterEndpoint` Configuration & Troubleshooting:**
   - Configure `DeadLetterEndpoint` under `ServiceBroker:Transport:Endpoints` or `ServiceBroker:Transport:EndpointRoutes` (for dynamically registered client endpoints). Redirected messages land in the target endpoint's paired native DLQ (`[sb].[q_{target}_dlq]`), emit `EventId 3003` (`MessageDeadLetteredToCustomEndpoint`), preserve `OriginalEndpoint`, and display a badge on the Endpoints table and topology SVG.
   - **Startup validation failures:** Check that the target slug is valid, declared in `Endpoints`, does not conflict between `Endpoints` and `EndpointRoutes`, and forms no self-loop (`A -> A`) or multi-hop cycle (`A -> B -> A`, `A -> B -> C -> B`).
   - **Audit logging:** Mutating DLQ calls emit `EventId 6106` with sanitized targets (`endpoint:{name}`, `endpoint:{name}[filtered]`, `endpoint:{name}->target:{targetEndpoint}`, or `endpoint:{name}->target:{targetEndpoint}[filtered]`) and never log payloads or secrets.
   - **Scan limit reached (`hasMore: true`):** If matching messages sit behind more than `MaxDeadLetterScanCount` entries or `MaxDeadLetterScanBytes`, tighten filters, purge/replay older head entries in batches, or temporarily raise the scan limits.

### 5.3 Database Restore with `NEW_BROKER`
When restoring a production database into staging using `ALTER DATABASE [<Db>] SET NEW_BROKER WITH ROLLBACK IMMEDIATE`, `ServiceBroker.Net.Service` automatically detects the changed `service_broker_guid`, purges stale rows from `[sb].[DialogPool]`, `[sb].[TSqlDialogPool]`, `[sb].[DelayedRetryState]`, `[sb].[ScheduledMessages]`, and `[sb].[TemporaryEndpoints]`, **preserves** `[sb].[RecurringSchedules]` definitions while resetting `[ConversationHandle] = NULL`, and opens fresh pooled dialogs without manual intervention. On broker startup, `ScheduledMessageWorker` automatically reconciles and re-arms active (`IsPaused = 0`) recurring schedules whose `ConversationHandle IS NULL` (`EventId 2016`).

### 5.4 Orphaned Dialog Cleanup (Rare Emergency Only, `ADR-003`, `ADR-012`)
Automated runtime code **never** executes `END CONVERSATION WITH CLEANUP`. For rare emergency cleanup of leaked dialogs from decommissioned remote services:
1. Temporarily set `ServiceBroker__Management__AllowAdministrativeDialogCleanup=true`.
2. Invoke `POST /api/v1/admin/cleanup-dialogs` with explicit double confirmation:
   ```json
   { "confirmForce": true, "olderThanMinutes": 60, "maxDialogs": 100 }
   ```
3. Reset `AllowAdministrativeDialogCleanup=false` after cleanup.

---

## 6. Temporary / Per-Instance Fan-Out Endpoints

Temporary fan-out endpoints allow horizontally scaled service replicas to receive isolated copies of broadcast events using ephemeral `tmp-{prefix}-{hash12}` SQL queues tracked in Schema v3 (`[sb].[TemporaryEndpoints]`).

### 6.1 Monitoring in WebUI & Management API
- **Monitoring WebUI (`/`):**
  - Displays the **Ephemeral** KPI (`#kpiEphemeral`) separately from durable **Endpoints** (`#kpiEndpoints`).
  - Lists temporary endpoints in a visually separated **Ephemeral Fan-Out Endpoints** card (`#ephemeralEndpointsCard` / `#ephemeralEndpointsBody`) with an `Ephemeral` badge (`.badge-ephemeral`), **Owner Instance**, **Status** (`Active`, `Expired`, or `DISABLED`), **Queue**, **Depth**, **Expiry (UTC) / TTL**, **DLQ** (`Disabled` when `hasDeadLetterQueue == false`), and gated **Inspect DLQ** actions.
  - Excludes DLQ-less temporary endpoints from `#dlqEndpointSelect` and renders temporary topology SVG nodes with a violet dashed stroke (`[Ephemeral]`) and muted `No DLQ` box when DLQ is disabled.
- **Management REST API (`:5000`):**
  - `GET /api/v1/diagnostics/overview` includes temporary endpoints in `endpoints[]` with `isTemporary`, `expiresAtUtc`, `ownerInstanceId`, and `hasDeadLetterQueue`.
  - DLQ peek/replay/purge endpoints return `404 Not Found` (`ManagementResourceNotFoundException`) when targeting a temporary endpoint with `hasDeadLetterQueue == false`.

### 6.2 Configuration & Zero-DDL Guardrails

```json
{
  "ServiceBroker": {
    "SqlServer": {
      "ProvisioningMode": "ValidateOnly",
      "AllowTemporaryEndpointDdl": true,
      "MaxTemporaryEndpoints": 256,
      "TemporaryEndpointReaperInterval": "00:00:30",
      "MaxTemporaryEndpointTtl": "01:00:00"
    }
  }
}
```

| Setting | Default | Bounds / Behavior |
| :--- | :--- | :--- |
| `AllowTemporaryEndpointDdl` | `false` | Fail-closed guardrail for `ValidateOnly` and `None` modes (`AutoCreate` always allows temporary DDL). When `false`, temporary registration fails with `FailedPrecondition` (`EventId 7009`) and clients fail fast (`Client` `EventId 7003`). |
| `MaxTemporaryEndpoints` | `256` | Range `1..4096`. Enforced atomically via `sp_getapplock`, counting both `Active` (`0`) and `Draining` (`1`) rows. Same-owner re-registration remains idempotent even at the cap. |
| `TemporaryEndpointReaperInterval` | `00:00:30` | Must be `>= 1s`. Controls how often `TemporaryEndpointReaperWorker` sweeps expired and deferred-drop `Draining` rows. |
| `MaxTemporaryEndpointTtl` | `01:00:00` | Range `1s..24h`. Upper clamp applied to client-requested `TtlAfterDisconnect`. |

When using `ValidateOnly` with `AllowTemporaryEndpointDdl = true`, generate minimal DBA grants using `TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, roleName, includeTemporaryEndpointDdlGrants: true)`. The default (`false`) grants `SELECT, INSERT, UPDATE, DELETE` on `[sb].[TemporaryEndpoints]` with **zero DDL permissions**.

### 6.3 Feature #04 ACL Prefix Globs & Ownership Enforcement
- **ACL Layer:** `RegisterEndpoint` and `UnregisterEndpoint` require `BrokerAclOperation.RegisterEndpoint`; `ConsumeStream` requires `BrokerAclOperation.Consume`. With `ImplicitRegisterEndpointForConsumers = true` (default), a single prefix glob authorizes the full lifecycle:
  ```json
  {
    "Principal": "catalog-api",
    "AllowConsume": ["tmp-cache-sync-*"]
  }
  ```
- **Ownership Layer:** `[sb].[TemporaryEndpoints]` records both `OwnerPrincipalId` (when authenticated) and `OwnerInstanceId`. Cross-principal or cross-instance attempts to unregister, consume, or hijack an active temporary endpoint are denied (`PermissionDenied`, `EventId 7007`).

### 6.4 Diagnostics, Event IDs & Cardinality-Safe Metrics

Inspect active and draining rows directly in SQL Server:
```sql
SELECT [EndpointName], [State], [OwnerInstanceId], [OwnerPrincipalId],
       [DeadLetterQueueName], [LastHeartbeatUtc], [ExpiresAtUtc]
FROM [sb].[TemporaryEndpoints]
ORDER BY [State] DESC, [ExpiresAtUtc] ASC;
```

**Cardinality-Safe OpenTelemetry Metrics:**
- Every per-endpoint metric on both Client and Service collapses temporary endpoint names to `messaging.destination.name = "tmp:*"` (`ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel`), preventing unbounded time-series cardinality. Full endpoint slugs remain in `Activity` spans and structured logs.
- Dedicated bounded instruments:
  - `servicebroker.temporary_endpoints.active` (`UpDownCounter<long>`, unit `{endpoint}`)
  - `servicebroker.temporary_endpoints.created` (`Counter<long>`, unit `{endpoint}`)
  - `servicebroker.temporary_endpoints.removed` (`Counter<long>`, unit `{endpoint}`, tagged by `servicebroker.temporary.reason`: `unregistered` or `reaped`)
  - `servicebroker.temporary_endpoints.reap_deferred` (`Counter<long>`, unit `{event}`)

**Troubleshooting by Event ID:**

| Component | EventId | Name | Level | Diagnosis / Remediation |
| :--- | :---: | :--- | :--- | :--- |
| Service | `3006` | `TemporaryEndpointDeadLetterSkipped` | `Information` | Terminal failure on a DLQ-less temporary endpoint skipped SQL DLQ write cleanly (any configured `CustomErrorEndpoint` or `PublishFaults` still executed). |
| Service | `7001` | `TemporaryEndpointRegistered` | `Information` | Temporary endpoint created or renewed. |
| Service | `7002` | `TemporaryEndpointUnregistered` | `Information` | Temporary endpoint unregistered and dropped gracefully. |
| Service | `7003` | `TemporaryEndpointDropDeferred` | `Warning` | `DROP SERVICE`/`DROP QUEUE` hit lock contention (`LOCK_TIMEOUT 3000`); row stays `State = Draining (1)` and `TemporaryEndpointReaperWorker` retries automatically. Investigate sustained occurrences for stuck `WAITFOR (RECEIVE)` sessions or open dialogs. |
| Service | `7004` | `TemporaryEndpointOrphanReaped` | `Information` | Expired temporary endpoint reaped cleanly (zero `WITH CLEANUP`). Frequent events indicate ungraceful pod kills or `TtlAfterDisconnect` shorter than reconnect time. |
| Service | `7005` / `7006` | `TemporaryEndpointReaperTransientOutage` / `Recovered` | `Warning` / `Information` | Transient SQL outage during reaper tick and subsequent recovery. |
| Service | `7007` | `TemporaryEndpointOwnershipDenied` | `Warning` | Ownership mismatch on register/consume/unregister; verify `ClientInstanceId` uniqueness and principal identity. |
| Service | `7008` | `TemporaryEndpointLimitReached` | `Warning` | Total `Active` + `Draining` rows reached `MaxTemporaryEndpoints`. Check for crash-looping replicas leaving un-reaped orphans, lower `TtlAfterDisconnect`, or raise `MaxTemporaryEndpoints`. |
| Service | `7009` | `TemporaryEndpointDdlRejected` | `Warning` | Registration rejected because `ProvisioningMode` is `ValidateOnly`/`None` and `AllowTemporaryEndpointDdl = false`. |
| Client | `7001` | `TemporaryEndpointUnregistered` | `Information` | Client unregistered temporary endpoint gracefully during shutdown. |
| Client | `7002` | `TemporaryEndpointUnregisterFailed` | `Warning` | Graceful `UnregisterEndpoint` RPC failed; broker reaper will clean up after `TtlAfterDisconnect`. |
| Client | `7003` | `TemporaryEndpointValidationRejected` | `Error` | Client failed fast on `FailedPrecondition` (`ValidateOnly`/`None` with `AllowTemporaryEndpointDdl = false`). Enable `AllowTemporaryEndpointDdl` with minimal DDL grants or switch to durable endpoints. |

---

## 7. Batch Consumers (`IConsumer<Batch<T>>`) — Sizing & Troubleshooting

Batch consumers require **zero** SQL schema changes (`CurrentSchemaVersion` remains `3`) and **zero** Monitoring WebUI changes. Endpoints with batch consumers automatically send `allow_pipelined_batch_delivery = true` on `ConsumeStreamInit` (field `7`, leaving non-batch streams untouched).

### 7.1 Credit, Worker & Connection Pool Sizing

| Setting | Component | Default | Guidance |
| :--- | :--- | :---: | :--- |
| `MaxClientCreditsPerStream` | Service (`SqlServerTransportOptions`) | `256` | Must be `>=` every batch endpoint's `EffectiveInitialCredits` (`Math.Max(ConcurrencyLimit, sum(MessageLimit * BatchConcurrencyLimit))`). Client fails fast if `EffectiveInitialCredits > 4096` and logs `EventId 8003` when `> 256`; broker rejects violating streams with `InvalidArgument`. |
| `DialogPoolSize` | Service (`SqlServerTransportOptions`) | `16` | Range `1..256`. Controls parallel SQL conversation groups for unpartitioned sends and feeds the pipelined worker formula below. |
| `MaxTotalSqlReceiveWorkers` | Service (`SqlServerTransportOptions`) | `64` | Upper bound on concurrent SQL receive workers per stream (`workerCount = Math.Clamp(Math.Min(initialCredits, Math.Max(DialogPoolSize, initialCredits / effectiveBatchSize)), 1, MaxTotalSqlReceiveWorkers)`). |
| `Max Pool Size` | SQL connection string | *(conn string)* | Keep strictly larger than `MaxTotalSqlReceiveWorkers + 3` with `>= 30%` headroom (e.g., `128` for `MaxTotalSqlReceiveWorkers = 64`). Never enable `MultipleActiveResultSets=True`. |

### 7.2 `TimeLimit` vs. SQL Transaction Log Hold Time

Because `ServiceBroker.Net.Service` holds the outer SQL `RECEIVE` transaction open from dispatch until all pipelined items settle:
- **Keep `BatchOptions.TimeLimit <= 5s`** in production (the SDK allows up to `30s`, default `1s`). Long collection windows on quiet queues hold open SQL Server transactions, delay transaction log truncation, and lock the received conversation group(s) longer than necessary.
- Keep `DeliveryLeaseTimeout` (default `30s`) and `MaxDeliveryLeaseDuration` (default `5m`) well above `TimeLimit + worst-case batch processing time`. `DeliveryLeaseHeartbeater` extends leases automatically while items wait in the buffer and during consumer execution.
- Prefer **Tier 2 `UseDelayedRedelivery`** over long Tier 1 immediate retry delays so failed batches release SQL transaction locks promptly.

### 7.3 OpenTelemetry Monitoring

- **Traces (`ActivitySource` `"ServiceBroker.Net"`):** Each batch invocation emits a `process {endpoint}` (`ActivityKind.Consumer`) span linking up to `128` remote item `traceparent` headers, tagged with `messaging.batch.message_count` and bounded `servicebroker.batch.completion_mode` (`message_limit`, `time_limit`, or `shutdown`).
- **Metrics (`Meter` `"ServiceBroker.Net"`):**
  - `servicebroker.batch.size` (`Histogram<int>`, unit `{message}`) — watch for distributions pinned at `1` or small partial counts (signals `TimeLimit` firing too early, low `DialogPoolSize`, or insufficient upstream traffic) vs. consistently hitting `MessageLimit`.
  - `servicebroker.batch.process.duration` (`Histogram<double>`, unit `ms`) — track p95/p99 batch handler latency against `DeliveryLeaseTimeout` and `MaxDeliveryLeaseDuration`.
  - Both histograms use cardinality-safe `messaging.destination.name` (temporary endpoints collapse to `"tmp:*"`) plus `servicebroker.batch.completion_mode`, `servicebroker.outcome`, and `servicebroker.component = "client"`.

### 7.4 Troubleshooting by Event ID (`8001`–`8003`)

| EventId | Name | Level | Diagnosis / Remediation |
| :---: | :--- | :--- | :--- |
| `8001` | `BatchFlushed` | `Debug` | Normal batch flush event reporting `BatchSize`, `MessageTypeUrn`, `EndpointName`, and `CompletionMode`. Enable `Debug` logging temporarily to diagnose unexpected `TimeLimit` or `Shutdown` flushes. |
| `8002` | `BatchImmediateRetryScheduled` | `Warning` | Batch consumer threw an exception; all item outgoing buffers were cleared and Tier 1 immediate retry was scheduled across the same batch items. Persistent occurrences indicate downstream bulk-write failures, transient lock contention, or a missing `Ignore<T>` rule. |
| `8003` | `BatchCreditsExceedDefaultServerLimit` | `Warning` | The endpoint's `EffectiveInitialCredits` exceeds the default server `MaxClientCreditsPerStream` (`256`). Raise `ServiceBroker:SqlServer:MaxClientCreditsPerStream` (and check SQL `Max Pool Size` / `MaxTotalSqlReceiveWorkers`) or reduce batch `MessageLimit` / `ConcurrencyLimit` to prevent `InvalidArgument` rejections on stream open. |

---

## 8. Recurring CRON Scheduling (Schema v4)

Recurring CRON schedules run natively on SQL Server Service Broker's `BEGIN CONVERSATION TIMER` engine (`[sb].[q_scheduler]` + `ScheduledMessageWorker`) with zero table polling and zero `WITH CLEANUP`.

### 8.1 Schema v4 Objects & Least-Privilege Grants

Schema v4 (`TopologyModel.CurrentSchemaVersion = 4`, `LibraryVersion = "2.3.0"`) adds `[sb].[RecurringSchedules]` and two indexes:

- **Primary Key:** `PK_{schema}_RecurringSchedules` clustered on `([ScheduleKey])` (`NVARCHAR(128)` URL-safe allowlist).
- **Origin Column:** `[Origin] TINYINT NOT NULL DEFAULT (0)` (`0 = Grpc`, `1 = Manual`).
- **Filtered Unique Index:** `UX_{schema}_RecurringSchedules_ConversationHandle` on `([ConversationHandle]) WHERE [ConversationHandle] IS NOT NULL` — enforces 1:1 active timer uniqueness while allowing unlimited paused rows (`ConversationHandle = NULL`).
- **Listing Index:** `IX_{schema}_RecurringSchedules_IsPaused_NextFireTimeUtc` on `([IsPaused], [NextFireTimeUtc] ASC)` including `[ScheduleKey]`, `[Origin]`, `[CronExpression]`, `[TimeZoneId]`, `[MisfirePolicy]`, `[OperationKind]`, `[TargetEndpoint]`, `[PartitionKey]`, `[TimeToLiveMs]`, `[LastFireTimeUtc]`, `[TotalFireCount]`, `[CreatedAtUtc]`, `[UpdatedAtUtc]`.
- **Runtime DML Grant (`sb_service_runtime`):** `GRANT SELECT, INSERT, UPDATE, DELETE ON [{schema}].[RecurringSchedules] TO [sb_service_runtime];` (**zero DDL permissions**).

### 8.2 Zero-DDL Production Upgrade (Schema v3 -> v4)

1. **Export the idempotent Schema v4 script from staging or CI:**
   ```bash
   curl -s "http://servicebroker-service:5000/api/v1/topology/script?grantRole=sb_service_runtime" | jq -r .script > deploy-topology-v4.sql
   ```
2. **Apply `deploy-topology-v4.sql` via your DBA / CI pipeline** (idempotent — creates `[sb].[RecurringSchedules]`, both indexes, `sb_service_runtime` DML grants, and records Schema v4 in `[sb].[SchemaVersions]`).
3. **Run `ServiceBroker.Net.Service` with `ProvisioningMode=ValidateOnly`:** startup verifies the table, both indexes, and Schema v4 read-only without executing any DDL.

### 8.3 Operational Ownership, Pause Preservation & `SET NEW_BROKER`

- **Rolling Deployments Preserve Operator Pauses:** Multi-replica `UpsertRecurringSchedule` calls serialize via `UPDLOCK, HOLDLOCK` on `[ScheduleKey]`; updating an existing paused schedule (`IsPaused = 1`) updates its definition while keeping `IsPaused = 1` until explicitly resumed.
- **`Grpc` vs. `Manual` Origin Ownership:**
  - `Grpc` (`Origin = 0`) definitions are owned by versioned application code (`IRecurringMessageScheduler` / `AddRecurringSend` / `AddRecurringPublish`). WebUI omits `Edit`, and `PUT /api/v1/recurring/{key}` returns `403 Forbidden`.
  - `Manual` (`Origin = 1`) definitions are created/edited via `POST`/`PUT /api/v1/recurring` and the WebUI modal. gRPC `UpsertRecurringSchedule` targeting an existing `Manual` key fails closed with `StatusCode.FailedPrecondition` (`RecurringScheduleOriginConflictException`), preventing silent overwrite conflicts.
  - Partial `PUT /api/v1/recurring/{key}` requests preserve stored `Payload`/`Headers` verbatim whenever omitted (`null`), allowing operators without `PayloadReader` (or with `EnablePayloadInspection = false`) to safely edit CRON/timezone/misfire/TTL settings without clobbering redacted payloads.
  - Operational controls (`Inspect`, `Pause`, `Resume`, `Trigger Now`, `Delete`) work identically on both origins.
- **`SET NEW_BROKER` Recovery:** Database restores with `SET NEW_BROKER` preserve all schedule definitions in `[sb].[RecurringSchedules]` and clear `[ConversationHandle] = NULL`. On startup, `ScheduledMessageWorker` automatically re-arms all active (`IsPaused = 0`) schedules (`EventId 2016`).
- **Misfire Grace Period:** Tune `ServiceBroker:RecurringMisfireGracePeriod` (default `00:01:00`, valid `1s..24h`) so normal 1–2s SQL timer granularity never triggers `SkipMissed`.

### 8.4 OpenTelemetry Metrics (`servicebroker.recurring.*`)

All 6 recurring counters use **bounded-cardinality tags only** — `servicebroker.recurring.schedule_key` is attached strictly to tracing `Activity` spans, never to metric series:

| Metric Name | Instrument | Unit | Tags |
| :--- | :--- | :---: | :--- |
| `servicebroker.recurring.upserted` | `Counter<long>` | `{schedule}` | `servicebroker.component` |
| `servicebroker.recurring.fired` | `Counter<long>` | `{message}` | `messaging.destination.name`, `servicebroker.recurring.trigger_kind` (`timer`, `manual`, `misfire_catchup`) |
| `servicebroker.recurring.misfires_skipped` | `Counter<long>` | `{event}` | `messaging.destination.name` |
| `servicebroker.recurring.paused` | `Counter<long>` | `{schedule}` | `servicebroker.component` |
| `servicebroker.recurring.resumed` | `Counter<long>` | `{schedule}` | `servicebroker.component` |
| `servicebroker.recurring.deleted` | `Counter<long>` | `{schedule}` | `servicebroker.component` |

### 8.5 Structured Log Event IDs (`2008`–`2016`, Client `9001`)

| Component | EventId | Name | Level | Meaning / Action |
| :--- | :---: | :--- | :--- | :--- |
| Service | `2008` | `RecurringScheduleUpserted` | `Information` | Schedule created or updated (includes `Origin`, `Target`, `IsPaused`, `NextFireTimeUtc`). |
| Service | `2009` | `RecurringScheduleFired` | `Information` | Schedule fired a message (`MessageId`, `Target`, `TriggerKind`, `NextFireTimeUtc`). |
| Service | `2010` | `RecurringScheduleMisfireSkipped` | `Warning` | Missed firing exceeded `RecurringMisfireGracePeriod` and was skipped under `SkipMissed`; advanced to next future occurrence. |
| Service | `2011` | `RecurringSchedulePaused` | `Information` | Recurring schedule paused and timer dialog scheduled for close. |
| Service | `2012` | `RecurringScheduleResumed` | `Information` | Recurring schedule resumed and fresh timer armed. |
| Service | `2013` | `RecurringScheduleTriggered` | `Information` | Immediate manual `Trigger Now` dispatch executed without altering pause state or `NextFireTimeUtc`. |
| Service | `2014` | `RecurringScheduleDeleted` | `Information` | Recurring schedule removed and active timer dialog scheduled for close. |
| Service | `2015` | `RecurringScheduleDialogCloseFailed` | `Warning` | Best-effort autonomous Transaction 2 dialog close failed; `ScheduledMessageWorker` cleans up the orphaned handle when its timer wakes. |
| Service | `2016` | `RecurringScheduleOrphanTimersReconciled` | `Information` | Startup reconciliation re-armed active schedules with `ConversationHandle IS NULL` (e.g., after `SET NEW_BROKER`). |
| Client | `9001` | `RecurringSchedulesDeclaredOnStartup` | `Information` | Client host idempotently declared configured startup recurring schedules during `StartAsync`. |

---

## 9. T-SQL Native Producer Onboarding (`sb_sql_producer`, Schema v5)

Schema v5 (`TopologyModel.CurrentSchemaVersion = 5`, `LibraryVersion = "2.4.0"`) adds the zero-polling native T-SQL enqueue bridge: queue `[sb].[q_tsql_initiator]`, service `//servicebroker.net/services/system/tsql-initiator`, table `[sb].[TSqlDialogPool]`, and stored procedures `[sb].[sp_Send]` and `[sb].[sp_Publish]`.

### 9.1 Least-Privilege Provisioning & Role Creation

1. **Export the idempotent Schema v5 script with both runtime and T-SQL producer grants:**
   ```bash
   curl -s "http://servicebroker-service:5000/api/v1/topology/script?grantRole=sb_service_runtime&sqlProducerRole=sb_sql_producer" | jq -r .script > deploy-topology-v5.sql
   ```
2. **Create the `[sb_sql_producer]` role (if absent), apply `deploy-topology-v5.sql`, and add ERP/ETL logins:**
   ```sql
   IF DATABASE_PRINCIPAL_ID(N'sb_sql_producer') IS NULL
       CREATE ROLE [sb_sql_producer];
   GO
   -- Execute deploy-topology-v5.sql here (grants strictly EXECUTE on [sb].[sp_Send] and [sb].[sp_Publish])
   ALTER ROLE [sb_sql_producer] ADD MEMBER [erp_app_login];
   ALTER ROLE [sb_sql_producer] ADD MEMBER [etl_batch_login];
   GO
   ```
   Members of `[sb_sql_producer]` receive **zero** `RECEIVE` grants, **zero** DDL permissions, **zero** direct table access (`[sb].[Subscriptions]`, `[sb].[TSqlDialogPool]`), and **zero** direct `SEND ON SERVICE` grants.

### 9.2 Security Rationale (`WITH EXECUTE AS OWNER` + `TRUSTWORTHY = OFF`)

- SQL Server ownership chaining does not bypass `SEND ON SERVICE` or `sys.services` `VIEW DEFINITION` checks.
- Both `[sb].[sp_Send]` and `[sb].[sp_Publish]` run `WITH EXECUTE AS OWNER` inside the current database sandbox (**compatible with `TRUSTWORTHY = OFF`**) and contain **strictly zero dynamic SQL** (`EXEC`/`sp_executesql`).
- Strict allowlist validation on `@TargetEndpoint` (`^[a-z0-9][a-z0-9_-]{0,63}$` verified under `{servicePrefix}/services/{endpoint}` in `sys.services`) prevents targeting system queues, DLQs, or arbitrary objects.
- Schema upgrades use `CREATE OR ALTER PROCEDURE`, preserving existing `GRANT EXECUTE` permissions automatically.

### 9.3 Trigger Batching & Operational Best Practices

- Keep `AFTER INSERT`/`AFTER UPDATE` triggers lightweight: avoid external calls inside triggers, set `SET NOCOUNT ON;`, and process `inserted` rows in deterministic ascending key order to minimize lock contention and deadlocks.
- Warm pooled slots in `[sb].[TSqlDialogPool]` perform plain `SELECT` reads only (zero per-message updates, zero `UPDLOCK`, zero `END CONVERSATION`), keeping concurrent ERP transactions unblocked.
- `TSqlInitiatorCleanerWorker` drains `EndDialog`/`Error` system messages on `[sb].[q_tsql_initiator]` and rotates expired dialogs asynchronously using a deadlock-free two-transaction handoff (zero `WITH CLEANUP`).
- `NEW_BROKER` detection purges `[sb].[TSqlDialogPool]` automatically alongside `[sb].[DialogPool]`, so fresh pooled dialogs open seamlessly on the next enqueue.
- Validate Schema v5 upgrades in `ProvisioningMode=ValidateOnly`: startup verifies `[sb].[TSqlDialogPool]`, `[sb].[q_tsql_initiator]`, `//servicebroker.net/services/system/tsql-initiator`, `[sb].[sp_Send]`, and `[sb].[sp_Publish]` read-only without executing DDL.

### 9.4 Observability: Metrics (`servicebroker.tsql.*`) & Event IDs (`4013`–`4016`)

| Metric Name | Instrument | Unit | Tags |
| :--- | :--- | :---: | :--- |
| `servicebroker.tsql.messages.received` | `Counter<long>` | `{message}` | `messaging.destination.name` (cardinality-safe) |
| `servicebroker.tsql.dialogs.rotated` | `Counter<long>` | `{dialog}` | *(none)* |
| `servicebroker.tsql.dialogs.cleaned` | `Counter<long>` | `{dialog}` | *(none)* |

| Component | EventId | Name | Level | Meaning / Action |
| :--- | :---: | :--- | :--- | :--- |
| Service | `4013` | `TSqlInitiatorCleanerTransientOutage` | `Warning` | T-SQL initiator cleaner or rotation loop encountered a transient SQL outage; retrying after backoff. |
| Service | `4014` | `TSqlInitiatorCleanerConnectivityRecovered` | `Information` | T-SQL initiator cleaner loop recovered SQL connectivity cleanly. |
| Service | `4015` | `TSqlDialogPoolRotated` | `Information` | Expired `[sb].[TSqlDialogPool]` slot rotated cleanly via two-transaction handoff. |
| Service | `4016` | `TSqlDialogOldHandleCloseFailed` | `Warning` | Closing the superseded `[sb].[TSqlDialogPool]` dialog handle failed post-swap (non-fatal; Tx 1 swap already committed). |

---

## 10. Topic Wildcard Routing Keys, Header Routing & Alternate Endpoints (Schema v6)

Schema v6 (`TopologyModel.CurrentSchemaVersion = 6`, `LibraryVersion = "2.5.0"`) upgrades `[sb].[Subscriptions]` in place and adds `[sb].[fn_MatchRoutingKey]` with full backward compatibility for existing unfiltered subscriptions (`BindingKey = ""`).

### 10.1 Schema v5 -> v6 Upgrade & `ValidateOnly` Checks

1. **Export the idempotent Schema v6 script:**
   ```bash
   curl -s "http://servicebroker-service:5000/api/v1/topology/script?grantRole=sb_service_runtime&sqlProducerRole=sb_sql_producer" | jq -r .script > deploy-topology-v6.sql
   ```
2. **Apply `deploy-topology-v6.sql` via your DBA / CI pipeline** (or run `ProvisioningMode=AutoCreate` in dev/staging). Existing v5 rows are preserved with `BindingKey = N''`, `RoutingKeyPattern = NULL`, `HeaderFiltersJson = NULL`, and `MatchAllHeaders = 1`.
   - `sb_service_runtime` retains strictly DML permissions (**zero DDL**).
   - `sb_sql_producer` retains strictly `GRANT EXECUTE` on `[sb].[sp_Send]` and `[sb].[sp_Publish]` (no extra grants needed for `[sb].[fn_MatchRoutingKey]` because `sp_Publish` runs `WITH EXECUTE AS OWNER`).
3. **Read-only `ValidateOnly` checks:** At startup, `ValidateOnly` verifies:
   - `COLUMN:[sb].[Subscriptions].[BindingKey]`, `[RoutingKeyPattern]`, `[HeaderFiltersJson]`, and `[MatchAllHeaders]`
   - `PRIMARY KEY:[sb].[Subscriptions].(BindingKey)` (3-column composite PK)
   - `FUNCTION:[sb].[fn_MatchRoutingKey]`
4. **Rolling upgrade ordering & compatibility notes:**
   - **Upgrade the broker before clients:** Apply Schema v6 and roll out `ServiceBroker.Net.Service` before deploying clients that register filtered bindings or publish with `RoutingKey`. Older broker replicas ignore unknown proto3 fields, registering unfiltered catch-all rows and dropping `routing_key`.
   - **Mixed-version client replicas:** An older client replica re-registering the same endpoint sends no `subscription_bindings` and replaces any existing filtered bindings with an unfiltered catch-all row (logging `EventId 1018`). Drain older replicas during rollout or re-register newer replicas afterward.
   - **Stricter T-SQL `@RoutingKey` validation (`THROW 51012`):** Schema v5 accepted arbitrary `NVARCHAR(256)` strings for `@RoutingKey`. Schema v6 validates dot-delimited `[a-zA-Z0-9_-]` segments (max 255 chars, max 64 segments, no wildcards, spaces, slashes, or colons) and rejects non-conforming calls with error `51012`.
   - **Subscription lock timeout (`THROW 51013`):** `[sb].[sp_Publish]` acquires a shared transaction-scoped `sys.sp_getapplock` (`@LockOwner = 'Transaction'`, `@DbPrincipal = 'public'`) synchronized with subscriber re-registration and releases it immediately via `sys.sp_releaseapplock` right after reading `[sb].[Subscriptions]`. When called with `@@TRANCOUNT = 0`, it wraps the scan in `SET XACT_ABORT ON` + a local transaction (restoring the caller's `XACT_ABORT` option afterward) so client command timeouts roll back cleanly without leaking locks, while open caller transactions do not hold the lock across subsequent work and concurrent updates remain safe when `READ_COMMITTED_SNAPSHOT` is `OFF`.

### 10.2 Observability: Bounded Metric & Event IDs (`1014`–`1032`, `2017`–`2021`, `3007`, `4017`–`4018`)

- **Metric (`Meter` `"ServiceBroker.Net"`):**
  - `servicebroker.publish.alternate_routed` (`Counter<long>`, unit `{message}`): Tagged **strictly** with bounded `messaging.destination.name` (configured alternate endpoint name) and `servicebroker.message_type` (URN). Raw routing keys and patterns are never attached to metrics (only to trace `Activity` tags `servicebroker.routing_key` and `servicebroker.alternate_endpoint`).

| Component | EventId | Name | Level | Meaning / Action |
| :--- | :---: | :--- | :--- | :--- |
| Service | `1014` | `PublishRoutedToAlternate` | `Information` | Unroutable publish matched zero subscribers and was forwarded to the configured `AlternateEndpoint` (`sb-alternate-reason = "no-matching-subscribers"`). |
| Service | `1015` | `AlternateRoutingLoopPrevented` | `Warning` | Envelope reached `MaxAlternateRoutingHops` (default `3`, tracked via `sb-alternate-hops`) or carried a corrupt/legacy alternate marker without a hop count; alternate routing skipped to prevent a direct or multi-hop loop. |
| Service | `1016` | `FaultNotRoutedToAlternate` | `Warning` | Publishing a `Fault<T>` envelope to the alternate endpoint failed because the alternate endpoint was missing, too large, or exceeded header/serialization limits; logged once and dead-lettering proceeded normally with the original exception. |
| Service | `1017` | `CorruptSubscriptionRow` | `Error` | A `[sb].[Subscriptions]` row has unusable filter columns; publishing that message type fails until the subscriber re-registers or the row is deleted. |
| Service | `1018` | `FilteredBindingsReplacedByUnfiltered` | `Warning` | An endpoint registered a message type without filters and removed existing filtered binding(s); check for mixed older client replicas. |
| Service | `1019` | `CorruptSubscriptionRowListingFallback` | `Error` | `SqlSubscriptionStore` could not parse header filters while listing subscriptions; returned row without filters so operators can inspect and retire it. |
| Service | `1020` | `DialogPoolCallerTransactionFallback` | `Warning` | Autonomous second-connection acquisition failed (for example during connection pool exhaustion); `DialogPoolManager` adopted or created the dialog slot on the caller's active SQL transaction and deferred in-memory caching until commit so the receive queue is not poisoned. |
| Service | `1021` | `SubscriptionRegistryCallerTransactionFallback` | `Warning` | Autonomous second-connection acquisition failed while refreshing the cached subscription index; `SubscriptionRegistry` read `[sb].[Subscriptions]` on the caller's active SQL transaction and released the shared registration lock immediately afterward. |
| Service | `1022` | `QueuePoisonMessageHandlingMismatch` | `Warning` | `ValidateOnly` startup check detected that `sys.service_queues.is_poison_message_handling_enabled` differs from the configured topology value. Validation continues without altering the queue; the log message includes the exact `ALTER QUEUE ... WITH POISON_MESSAGE_HANDLING (STATUS = ON|OFF);` statement. |
| Service | `1023` | `QueuePoisonMessageHandlingAlterDeferred` | `Warning` | `QueuePoisonHandlingReconciler` deferred an `ALTER QUEUE` update due to active lock contention (`1222`/`1205`), transient connection loss on a temporary-endpoint renewal, or the ~2 s startup budget; `QueuePoisonHandlingReconcilerWorker` retries in the background every 10 s (`ValidateOnly`/`None` retry temporary queues only). The log message includes the manual SQL. |
| Service | `1024` | `QueuePoisonMessageHandlingAltered` | `Information` | `QueuePoisonHandlingReconciler` successfully applied a deferred or background `POISON_MESSAGE_HANDLING` update without changing queue `STATUS`. |
| Service | `1025` | `QueuePoisonMessageHandlingAlterFailed` | `Warning` | `QueuePoisonHandlingReconciler` encountered a non-lock failure (e.g., missing permission) or a transient connection loss during startup/registration while altering or reading `POISON_MESSAGE_HANDLING`; startup continues without blocking (transient startup failures schedule a background full rescan). |
| Service | `1026` | `BrokerStartupWaitingForSql` | `Warning` | `ServiceBroker.Net.Service` cannot yet reach SQL Server (or encountered an ambiguous boot-time login/database error `4060`/`4064`/`18456`); emitted once without stack trace while `/health/live` stays `200 OK` and `/health/ready` stays `503 Unhealthy`. |
| Service | `1027` | `BrokerStartupSqlReady` | `Information` | Startup topology initialization succeeded after waiting for SQL Server (reports elapsed seconds and attempt count). |
| Service | `1028` | `BrokerStartupRetryAttempt` | `Debug` | Subsequent startup retry attempt while waiting for SQL Server. |
| Service | `1029` | `GrpcSqlUnavailable` | `Warning` | A gRPC RPC failed due to a SQL Server outage, login, or TLS error; returned a neutral `Unavailable` message to the client while logging the scrubbed SQL summary server-side. |
| Service | `1030` | `PublishSubscriberEndpointNotFound` | `Warning` | Publish skipped a missing or inaccessible subscriber (verify the service exists and the SQL login has `SEND` and `VIEW DEFINITION` permissions); rate-limited to once per minute per subscriber while keeping the `[sb].[Subscriptions]` row. |
| Service | `1031` | `CrossDatabasePooledDialogsPurged` | `Warning` | Startup cleanup (serialized via exclusive transaction-scoped `sp_getapplock`) removed legacy/cross-database `[sb].[DialogPool]` and `[sb].[TSqlDialogPool]` rows lacking a configured `RemoteBrokerInstanceGuid` route and closed them with standard `END CONVERSATION`. |
| Service | `1032` | `GrpcEndpointNotFound` | `Warning` | A gRPC or Management API call could not access an endpoint (either missing in the current database or lacking `SEND` and `VIEW DEFINITION` permissions on the SQL service); returned a neutral `NotFound`/`404` status to the client. |
| Service | `2017` | `ScheduledMessageDispatchFailed` | `Error` | A scheduled message failed permanently at dispatch time (e.g., `EndpointNotFoundException`, header limit exceeded during alternate routing, invalid envelope/config, or `CorruptSubscriptionException`) and is always retained in `[sb].[ScheduledMessages]` with `Status = Failed` (`3`) even when `DeleteCompletedScheduledMessages` is `true` so `[sb].[q_scheduler]` is not poisoned. Inspect and remove failed rows via the WebUI **Scheduled** tab (which includes a status filter), `GET /api/v1/scheduled` (`?status=all|pending|failed`), `DELETE /api/v1/scheduled/{tokenId}`, or SQL (`SELECT`/`DELETE FROM [sb].[ScheduledMessages] WHERE [Status] = 3`). |
| Service | `2018` | `RecurringScheduleDispatchFailed` | `Error` | A recurring schedule firing failed permanently (including `EndpointNotFoundException` and `CorruptSubscriptionException`) and was skipped/re-armed so `[sb].[q_scheduler]` is not poisoned. |
| Service | `2019` | `ScheduledMessageDispatchDeferred` | `Warning` | `ScheduledMessageWorker` encountered a transient dispatch failure on a committable receive transaction; rolled back to the per-timer savepoint and re-armed the native conversation timer with growing backoff (zero outer rollbacks on `[sb].[q_scheduler]`). |
| Service | `2020` | `DelayedRetryDispatchDeferred` | `Warning` | `DelayedRetryWorker` encountered a transient dispatch failure on a committable receive transaction; rolled back to the per-timer savepoint and re-armed the native conversation timer with growing backoff (zero outer rollbacks on `[sb].[q_retry]`). |
| Service | `2021` | `DelayedRetryTargetEndpointNotFound` | `Error` | `DelayedRetryWorker` could not deliver a due retry because the target endpoint (or login permissions) and any surviving custom/paired DLQ were unavailable; preserved the full message in `[sb].[ScheduledMessages]` with `Status = Failed` (`3`) and ended the timer handle cleanly. |
| Service | `3007` | `DeadLetterCustomEndpointNotFoundFallback` | `Warning` | Configured custom `DeadLetterEndpoint` did not exist (or was inaccessible to the SQL login) when dead-lettering; fell back to the originating endpoint's own native DLQ (logging `EventId 3001`, not `3003`, or skipping for a DLQ-less temporary endpoint) without losing the message or blocking the queue. |
| Service | `4017` | `QueuePoisonReconcilerTransientOutage` | `Warning` | `QueuePoisonHandlingReconcilerWorker` encountered a transient SQL outage (including lost/killed connections during `ALTER QUEUE`) while retrying deferred queue updates; keeps queues pending and retries on the next 10 s tick. |
| Service | `4018` | `QueuePoisonReconcilerRecovered` | `Information` | `QueuePoisonHandlingReconcilerWorker` recovered SQL connectivity cleanly. |

### 10.3 `BindingKey`-Scoped Subscription Retirement & WebUI Subscriptions Tab

- **WebUI (`/` -> Subscriptions tab):** Displays 7 columns: `Message Type URN`, `Endpoint`, `Routing Key Pattern` (`Any key` when null), `Header Filters` (`ALL`/`ANY` badge + escaped `key=value` pills, or `None`), `Subscriber Service`, `Last Seen (UTC)`, and `Action` (`Retire` button carrying `data-binding-key`). The Overview endpoints table also marks the configured global `AlternateEndpoint` with an `Alternate` badge.
- **Tip for typed consumers on `AlternateEndpoint`:** Always bind a typed `IConsumer<T>` on your fallback endpoint with `ep.BindHeaders<T>(new Dictionary<string, string> { [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers });` so it does not register an unfiltered catch-all Pub/Sub subscription.
- **Management REST API (`DELETE /api/v1/subscriptions`):**
  - Provide `"bindingKey"` to retire **only** that single binding (sibling bindings for the same endpoint and message type remain active):
    ```bash
    curl -X DELETE "http://servicebroker-service:5000/api/v1/subscriptions" \
      -H "Content-Type: application/json" \
      -d '{
        "messageType": "urn:message:orders:order-submitted:v1",
        "subscriberService": "//servicebroker.net/services/eu-orders",
        "bindingKey": "<64-char-hex-binding-key>"
      }'
    ```
  - Omit `"bindingKey"` (or pass `null`) to retire all bindings for `(messageType, subscriberService)`.

### 10.4 Local Database Isolation (`CURRENT DATABASE`) & Startup Legacy Dialog Cleanup

- All local `BEGIN DIALOG` statements (`DialogPoolManager`, `RequestReplyCoordinator`, `TSqlInitiatorCleanerWorker`, and T-SQL bridge procedures) specify `'CURRENT DATABASE'` unless `EndpointRoutingOptions.RemoteBrokerInstanceGuid` is configured.
- Local dialog creation checks `sys.services` **or** `HAS_PERMS_BY_NAME(..., 'SERVICE', 'SEND')` in the same SQL batch and raises `EndpointNotFoundException` (gRPC `NotFound`, HTTP `404` `ProblemDetails`, neutral client text with server-side `EventId 1032` permission hint) immediately if neither holds.
- When all matching subscribers of an event are missing, `PublishAsync` / `PublishBatchAsync` (and consumer settlement publishes) route the event to the configured `AlternateEndpoint` (respecting `MaxAlternateRoutingHops`; `[sb].[sp_Publish]` has no `AlternateEndpoint` and returns `@MatchedSubscribers = 0`).
- At startup, `DialogPoolManager.PurgeCrossDatabaseDialogsAsync` acquires an exclusive transaction-scoped `sp_getapplock` (`ServiceBroker.Net:DialogPoolCrossDbCleanup:{schemaName}`), deletes pooled rows in `[sb].[DialogPool]` and `[sb].[TSqlDialogPool]` whose `sys.conversation_endpoints.far_broker_instance` is `NULL`, empty, unparseable, or different from the current database's `service_broker_guid` (without querying `sys.services` or `sys.transmission_queue`), skips targets with `RemoteBrokerInstanceGuid`, closes removed handles via standard `END CONVERSATION` (never `WITH CLEANUP`), and logs `EventId 1031` with the removed count.
- **Observed `sys.transmission_queue` behavior on SQL Server 2022:** When standard `END CONVERSATION @h` closes a legacy cross-database dialog that already has unsent messages waiting in `sys.transmission_queue` (e.g., error `916` under `TRUSTWORTHY OFF`), SQL Server transitions the endpoint from `CO` to `DO`, **retains** the unsent envelope messages in `sys.transmission_queue`, and queues an `EndDialog` message behind them (so 2 waiting messages become 4 `sys.transmission_queue` rows and remain there until delivered or manually cleared by an operator).
