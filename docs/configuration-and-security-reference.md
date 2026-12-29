# Configuration & Security Reference

Complete deployment, environment-variable, Management API, Dead-Letter Queue (DLQ), WebUI RBAC, and gRPC data-plane security reference for **`ServiceBroker.Net.Service`**.

- Back to [ServiceBroker.NET README](../README.md)
- Related: [DBA & Operations Runbook](./operations-runbook.md) · [Security Policy](../SECURITY.md) · [Helm Chart](../deploy/helm/servicebroker/README.md) · [Observability Pack](../deploy/observability/README.md) · [Developer Guide](./developer-guide.md)

---

## DevOps Quickstart: Running `ServiceBroker.Net.Service`

### Prerequisites

- Docker (with Docker Compose v2)
- An existing SQL Server 2022+ / Azure SQL Managed Instance (`COMPATIBILITY_LEVEL >= 160`) **or** use the optional bundled SQL Server 2022 container for local evaluation.

### Option A: Connect to an External SQL Server (Production Default)

**1. Enable Service Broker once on your target database:**

```sql
CREATE DATABASE [ServiceBroker];
GO
ALTER DATABASE [ServiceBroker] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;
GO
```

**2. Pull & start the pre-built GHCR image (or build from source):**

```bash
docker pull ghcr.io/monarch73/servicebroker.net:latest
docker run -d \
  -e ConnectionStrings__ServiceBroker="Server=my-sql-host,1433;Database=ServiceBroker;User Id=sb_runtime;Password=YourStrongPassword!;Encrypt=Mandatory;" \
  -p 5000:5000 \
  -p 5001:5001 \
  ghcr.io/monarch73/servicebroker.net:latest
```

*(Prefer building locally with Docker Compose? Run `SERVICEBROKER_SQL_CONNECTION="Server=my-sql-host,1433;Database=ServiceBroker;User Id=sb_runtime;Password=YourStrongPassword!;Encrypt=Mandatory;" docker compose -f deploy/docker-compose.service.yml up -d --build`, or build directly with `docker build -f src/ServiceBroker.Net.Service/Dockerfile -t servicebroker-service:latest .` from the repository root.)*

**3. Verify service health and open the Monitoring WebUI:**

```bash
curl http://localhost:5000/health/live   # 200 OK (process liveness)
curl http://localhost:5000/health/ready  # 200 OK (SQL, is_broker_enabled, queue status)
```

Open **`http://localhost:5000/`** in your browser to view the live SVG pipeline topology, queue/DLQ depths, connected gRPC clients, and management tools.

---

### Option B: Local Evaluation with Bundled SQL Server 2022 Container

**1. Start the optional local SQL Server 2022 container:**

```bash
export MSSQL_SA_PASSWORD="ServiceBroker!Dev2026"
docker compose -f deploy/docker-compose.service.yml --profile local-sql up -d --wait mssql
```

**2. Create the database with Service Broker enabled:**

```bash
docker compose -f deploy/docker-compose.service.yml exec -T mssql \
  /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C \
  -Q "IF DB_ID(N'ServiceBroker') IS NULL CREATE DATABASE [ServiceBroker]; ALTER DATABASE [ServiceBroker] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;"
```

**3. Start `ServiceBroker.Net.Service`:**

```bash
docker compose -f deploy/docker-compose.service.yml --profile local-sql up -d --build servicebroker-service
```

Check `http://localhost:5000/health/ready` and open **`http://localhost:5000/`**.

---

## Essential DevOps Configuration & Security Boundaries

`ServiceBroker.Net.Service` listens on **two independent ports** with built-in Kestrel port isolation so Kubernetes `NetworkPolicy` or firewalls can isolate them cleanly (requests for WebUI/Management/OpenAPI/Health on `:5001` return `404`, and gRPC requests on `:5000` return `404`):

| Port | Protocol | Purpose | Network Exposure |
| :---: | :--- | :--- | :--- |
| **`5000`** | HTTP/1.1 & HTTP/2 | Monitoring WebUI (`/`), Management REST API (`/api/v1/...`), OpenAPI (`/openapi/v1.json`), `/health/live`, `/health/ready` | Default `Anonymous` (internal trusted network only; `EventId 6101` warning outside `Development`) or opt-in `ServiceBroker:Security:Management` auth & RBAC |
| **`5001`** | HTTP/2 (gRPC) | Client data plane (`servicebroker.v1.BrokerService`) | Application services / cluster network |

### Environment Variables (`ServiceBroker.Net.Service`)

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `ConnectionStrings__ServiceBroker` | *(required)* | SQL Server connection string (`Max Pool Size` must exceed `MaxTotalSqlReceiveWorkers + 3`, e.g. `128`; `MultipleActiveResultSets=True` is rejected at startup). |
| `ServiceBroker__ProvisioningMode` | `AutoCreate` | `AutoCreate` (dev/staging), `ValidateOnly` (recommended for production with zero-DDL SQL login), or `None`. |
| `ServiceBroker__HttpPort` / `ServiceBroker__GrpcPort` | `5000` / `5001` | Independent HTTP control-plane and gRPC HTTP/2 ports. |
| `ServiceBroker__ReplyEndpointName` | *(null)* | Static pre-provisioned reply queue slug per replica (e.g., StatefulSet pod name) for zero-DDL Request/Response. |
| `ServiceBroker__Management__ReadOnlyMode` | `false` | Set `true` to disable DLQ replay/purge, scheduled message cancellation, recurring schedule mutations (create/edit/pause/resume/trigger/delete), & subscription deletion while keeping full live monitoring active. |
| `ServiceBroker__Management__EnablePayloadInspection` | `false` | Keep `false` in production so raw message payloads stay redacted on WebUI/REST API. |
| `ServiceBroker__Management__AllowAdministrativeDialogCleanup` | `false` | Set `true` to allow administrative SQL dialog cleanup endpoints in Management API. |
| `ServiceBroker__Management__DefaultDeadLetterPeekCount` | `50` | Default number of dead-letter messages returned when `maxCount` is omitted on `GET /api/v1/endpoints/{name}/dlq`. |
| `ServiceBroker__Management__MaxDeadLetterPeekCount` | `500` | Upper bound for `maxCount` accepted by dead-letter peek operations. |
| `ServiceBroker__Management__DefaultScheduledPeekCount` | `50` | Default number of pending scheduled messages returned when `maxCount` is omitted on `GET /api/v1/scheduled`. |
| `ServiceBroker__Management__MaxScheduledPeekCount` | `500` | Upper bound for `maxCount` accepted by scheduled message listing operations. |
| `ServiceBroker__Management__DefaultRecurringPeekCount` | `50` | Default number of recurring CRON schedules returned when `maxCount` is omitted on `GET /api/v1/recurring`. |
| `ServiceBroker__Management__MaxRecurringPeekCount` | `500` | Upper bound for `maxCount` accepted by recurring schedule listing operations. |
| `ServiceBroker__RecurringMisfireGracePeriod` | `00:01:00` | Grace window distinguishing normal SQL timer jitter from a misfire on recurring CRON schedules (valid `00:00:01`..`1.00:00:00`). |
| `ServiceBroker__Management__MaxDeadLetterReplayCount` | `500` | Upper bound for `MaxCount` accepted by dead-letter replay operations. |
| `ServiceBroker__Management__MaxDeadLetterPurgeCount` | `5000` | Upper bound for `MaxCount` accepted by dead-letter purge operations. |
| `ServiceBroker__Management__MaxDeadLetterScanCount` | `5000` | Maximum dead-letter queue entries scanned per selective peek, replay, or purge operation. |
| `ServiceBroker__Management__MaxDeadLetterScanBytes` | `67108864` | Maximum cumulative payload bytes scanned or buffered per selective peek, replay, or purge operation (`64 MiB`). |
| `ServiceBroker__Management__MaxDialogCleanupCount` | `500` | Upper bound for `MaxDialogs` accepted by administrative dialog cleanup operations. |
| `ServiceBroker__Management__MaxTransmissionQueueErrorsCount` | `50` | Maximum number of `sys.transmission_queue` error rows returned in management overview diagnostics. |
| `ServiceBroker__AlternateEndpoint` | *(null)* | Optional durable endpoint receiving published events that match zero subscribers (auto-included in topology provisioning/validation; rejects `tmp-*` slugs). |
| `ServiceBroker__AlternateEndpointsByMessageType__<urn>` | *(empty)* | Per-message-type alternate endpoint override keyed by logical URN (takes precedence over `AlternateEndpoint`). Because URNs contain `:`, call `SqlServerTransportOptions.BindFrom(IConfiguration section)` instead of plain `section.Bind(options)`. |
| `ServiceBroker__AllowTemporaryEndpointDdl` | `false` | Permits dynamic DDL for temporary fan-out endpoints when `ProvisioningMode` is `ValidateOnly` or `None` (`AutoCreate` always allows it). |
| `ServiceBroker__MaxTemporaryEndpoints` | `256` | Maximum concurrent temporary endpoints (counting `Active` and `Draining` rows; valid `1..4096`). |
| `ServiceBroker__TemporaryEndpointReaperInterval` | `00:00:30` | Sweep interval for reaping expired and deferred-drop (`Draining`) temporary endpoints. |
| `ServiceBroker__MaxTemporaryEndpointTtl` | `01:00:00` | Maximum server-enforced disconnect TTL for temporary endpoints (client requests are clamped; valid `1s..24h`). |
| `ServiceBroker__SqlStartupLoginRetryTimeout` | `00:01:00` | Maximum time startup retries ambiguous SQL login/open-database errors (`4060`, `4064`, `18456`) and TLS/certificate validation errors (`-2146893019`, `-2146893022`, `-2146893016`, etc.) before failing the host (`00:00:00` fails immediately). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | *(unset / disabled)* | Opt-in OTLP collector endpoint (e.g., `http://otel-collector:4317`). When unset or whitespace, zero OpenTelemetry exporter services are registered. See [Observability Pack](../deploy/observability/README.md). |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` | Standard OpenTelemetry SDK transport protocol (`grpc` or `http/protobuf`) used when `OTEL_EXPORTER_OTLP_ENDPOINT` is configured. |
| `OTEL_SERVICE_NAME` | `servicebroker-service` | OpenTelemetry resource `service.name` emitted for traces (`ActivitySource("ServiceBroker.Net")`) and metrics (`Meter("ServiceBroker.Net")`) when OTLP export is enabled. |

> **Zero-DDL Production Rollouts:** Export deterministic, credential-free T-SQL + least-privilege runtime grants (`sb_service_runtime`, zero DDL permissions) and optional T-SQL producer `EXECUTE`-only grants (`sb_sql_producer`) via `GET http://<service>:5000/api/v1/topology/script?grantRole=sb_service_runtime&sqlProducerRole=sb_sql_producer`, apply it via your DBA/CI pipeline, and run `ServiceBroker.Net.Service` with `ServiceBroker__ProvisioningMode=ValidateOnly`. Schema v6 (`LibraryVersion = "2.5.0"`) includes 8 metadata tables (`[sb].[SchemaVersions]`, `[sb].[Subscriptions]`, `[sb].[DialogPool]`, `[sb].[DelayedRetryState]`, `[sb].[ScheduledMessages]`, `[sb].[TemporaryEndpoints]`, `[sb].[RecurringSchedules]`, and `[sb].[TSqlDialogPool]`), `[sb].[q_scheduler]`, `[sb].[q_tsql_initiator]`, `//servicebroker.net/services/system/tsql-initiator`, the dedicated scheduler contract/service (`//servicebroker.net/v1/contracts/scheduler`), scalar function `[sb].[fn_MatchRoutingKey]`, and native enqueue stored procedures `[sb].[sp_Send]` and `[sb].[sp_Publish]`. Temporary fan-out endpoints fail closed in `ValidateOnly`/`None` unless `AllowTemporaryEndpointDdl=true` and minimal temporary DDL grants are applied. See the [DBA & Operations Runbook](./operations-runbook.md) for Kubernetes probes, OpenTelemetry setup, T-SQL producer onboarding, and incident procedures.

---

## Management API Summary (`:5000`)

| Endpoint | Purpose |
| :--- | :--- |
| `GET /api/v1/diagnostics/overview` | Live pipeline snapshot (`PipelineOverviewDto`, including `SchedulerQueueDepth`, `PendingScheduledMessageCount`, `ActiveRecurringScheduleCount`, and `TSqlInitiatorQueueDepth`). |
| `GET /api/v1/scheduled?maxCount=50` | Lists pending scheduled messages ordered by `ScheduledEnqueueTimeUtc ASC` (payloads/headers redacted unless `EnablePayloadInspection=true`). |
| `DELETE /api/v1/scheduled/{tokenId}` | Cancels a pending scheduled message (`403` in `ReadOnlyMode`, `400` on invalid GUID, `404` if not pending/unknown). |
| `GET /api/v1/recurring?maxCount=50` | Lists recurring CRON schedules ordered by `(IsPaused, NextFireTimeUtc)` including `origin` (`Grpc` vs `Manual`); payloads/headers redacted unless `EnablePayloadInspection=true` and caller holds `PayloadReader`. |
| `POST /api/v1/recurring` | Creates a `Manual` recurring CRON schedule (`Operator`, CSRF-protected, audited as `recurring:{key}`, `403` in `ReadOnlyMode`, `201 Created` with `Location`, `409 Conflict` if key exists for either origin, `400 Bad Request` on invalid input). |
| `PUT /api/v1/recurring/{key}` | Updates an existing `Manual` recurring CRON schedule (`Operator`, CSRF-protected, audited as `recurring:{key}`, `403` in `ReadOnlyMode` or when target origin is `Grpc`, `404` if unknown). Leaving `headers` or `payload` as `null` preserves stored values verbatim. |
| `POST /api/v1/recurring/{key}/pause` | Pauses a `Grpc` or `Manual` recurring schedule and stops its timer dialog (`Operator`, CSRF-protected, audited, `403` in `ReadOnlyMode`, `404` if unknown). |
| `POST /api/v1/recurring/{key}/resume` | Resumes a paused `Grpc` or `Manual` recurring schedule and arms a fresh timer (`Operator`, CSRF-protected, audited, `403` in `ReadOnlyMode`, `404` if unknown). |
| `POST /api/v1/recurring/{key}/trigger` | Immediately dispatches one instance of a `Grpc` or `Manual` recurring schedule without altering pause state or `NextFireTimeUtc` (`Operator`, CSRF-protected, audited, `403` in `ReadOnlyMode`, `404` if unknown). |
| `DELETE /api/v1/recurring/{key}` | Deletes a `Grpc` or `Manual` recurring schedule and stops its timer dialog (`Operator`, CSRF-protected, audited, `403` in `ReadOnlyMode`, `404` if unknown). |
| `GET /api/v1/endpoints/{name}/dlq` | Peeks dead-letter queue entries for an endpoint (metadata-only by default). Supports optional query filters `messageType`, `reason`, `olderThanUtc`, `newerThanUtc`, and `originalEndpoint`, returning `scannedCount` and `hasMore`. |
| `POST /api/v1/endpoints/{name}/dlq/replay` | Replays matching dead-lettered messages atomically back to their resolved target (optional filters, `messageIds`, and `targetEndpoint` override; increments `sb-dlq-replay-count`). |
| `DELETE /api/v1/endpoints/{name}/dlq` | Purges matching dead-lettered messages atomically from the endpoint DLQ (requires `confirm: true`; supports filters, `messageIds`, and `queueEntryKeys` including corrupt/unparseable rows). |
| `GET /api/v1/subscriptions` / `DELETE /api/v1/subscriptions` | Lists subscriptions (including `bindingKey`, `routingKeyPattern`, `headerFilters`, `matchAllHeaders`) or removes a single binding (when `bindingKey` is specified) / all bindings for `(messageType, subscriberService)` (when `bindingKey` is `null`). |
| `GET /api/v1/topology/script?grantRole=...&sqlProducerRole=...` / `POST /api/v1/topology/validate` | Generates idempotent Schema v6 T-SQL + least-privilege runtime grants (and optional `EXECUTE`-only `sb_sql_producer` grants for `sp_Send`/`sp_Publish`), or validates database topology. |
| `GET /api/v1/auth/me` | Returns `ManagementAuthMeDto` (`Cache-Control: no-store`) with resolved roles, effective `ManagementCapabilitiesDto`, and optional OIDC `LoginUrl`/`LogoutUrl`. |
| `GET /api/v1/auth/login` / `POST /api/v1/auth/logout` | Initiates OIDC Authorization Code + PKCE sign-in (open-redirect guarded) or signs out the cookie session (`OpenIdConnect` mode only; logout is CSRF-protected). |
| `POST /api/v1/admin/cleanup-dialogs` | Administrative orphaned dialog cleanup (requires `Admin` role and `AllowAdministrativeDialogCleanup=true`). |

---

## Selective DLQ Operations & Custom Error Routing (`DeadLetterEndpoint`)

Route terminal dead-letters from one or more endpoints to a shared native DLQ service (`//prefix/services/{deadLetterEndpoint}/dlq`) while preserving `OriginalEndpoint`, with startup and topology validation rejecting missing targets, `Endpoints`/`EndpointRoutes` conflicts, self-loops, and multi-hop cycles:

```json
{
  "ServiceBroker": {
    "Endpoints": [
      {
        "EndpointName": "orders",
        "EnableNativePoisonMessageHandling": false,
        "DeadLetterEndpoint": "shared-errors"
      },
      {
        "EndpointName": "shared-errors",
        "EnableNativePoisonMessageHandling": false
      }
    ],
    "EndpointRoutes": {
      "dynamic-orders": {
        "DeadLetterEndpoint": "shared-errors"
      }
    },
    "Management": {
      "MaxDeadLetterScanCount": 5000,
      "MaxDeadLetterScanBytes": 67108864
    }
  }
}
```

```bash
# Filtered peek (AND semantics across specified query parameters)
curl -G "http://localhost:5000/api/v1/endpoints/shared-errors/dlq" \
  --data-urlencode "maxCount=50" \
  --data-urlencode "messageType=urn:message:orders:submit-order:v1" \
  --data-urlencode "reason=RetryExhausted" \
  --data-urlencode "originalEndpoint=orders" \
  --data-urlencode "newerThanUtc=2026-01-01T00:00:00Z" \
  --data-urlencode "olderThanUtc=2026-12-31T23:59:59Z"

# Selective replay with optional targetEndpoint override (omit targetEndpoint to return to OriginalEndpoint)
curl -X POST "http://localhost:5000/api/v1/endpoints/shared-errors/dlq/replay" \
  -H "Content-Type: application/json" \
  -d '{
    "maxCount": 50,
    "messageType": "urn:message:orders:submit-order:v1",
    "reason": "RetryExhausted",
    "originalEndpoint": "orders",
    "targetEndpoint": "orders-retry"
  }'

# Selective purge targeting corrupt/unparseable entries via queueEntryKeys (and/or valid messageIds)
curl -X DELETE "http://localhost:5000/api/v1/endpoints/shared-errors/dlq" \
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

---

## Management API Auth, WebUI & RBAC

Control-plane authentication on port `:5000` is configured under **`ServiceBroker:Security:Management`** and uses non-colliding named schemes with **zero** global `DefaultScheme` or `FallbackPolicy` (keeping `:5000`/`:5001` dual-port isolation intact). **`Mode = Anonymous` remains the default** for trusted internal networks and emits a startup `Warning` (`EventId 6101`) outside `Development`.

| Mode | Named Scheme(s) | Behavior |
| :--- | :--- | :--- |
| **`Anonymous`** *(default)* | *(none)* | Open internal-network access; `EnablePayloadInspection` applies to all callers. Emits `EventId 6101` outside `Development`. |
| **`ApiKey`** | `ServiceBrokerManagementApiKey` | Constant-time SHA-256 verification of the `X-Api-Key` header against `Management.ApiKeys`. |
| **`JwtBearer`** | `ServiceBrokerManagementJwtBearer` | Validates OAuth 2.0 / OIDC JWT signature, issuer, audience, and lifetime from `Authorization: Bearer <token>`. |
| **`OpenIdConnect`** | `ServiceBrokerManagementOidc` + `ServiceBrokerManagementCookie` | Authorization Code + PKCE browser flow with `HttpOnly`, `SameSite=Strict`, `SaveTokens=false` cookie sessions, JSON `401`/`403` `ProblemDetails`, and CSRF protection (`Sec-Fetch-Site`, `Origin`, `X-Requested-With: ServiceBrokerWebUi`) on mutating cookie requests. |
| **`ForwardedHeaders`** | `ServiceBrokerManagementForwardedHeaders` | Fail-closed trusted reverse-proxy identity headers (`X-Forwarded-User` / `X-Forwarded-Roles`) verified against the raw TCP peer IP captured before `UseForwardedHeaders` using `TrustedProxies`/`TrustedNetworks` (catch-all `0.0.0.0/0` and `::/0` rejected at startup). |

Starting outside `Development` with `RequireHttpsMetadata = false` (`JwtBearer`/`OpenIdConnect`) or `RequireHttpsForwardedProto = false` (`ForwardedHeaders`) emits `Warning` `EventId 6102`. Auth and RBAC events are audited via `EventId 6103`–`6108` and bounded-cardinality metrics (`servicebroker.auth.attempts`, `servicebroker.authz.denied`).

**Hierarchical RBAC Matrix** (custom IdP role names map via `ServiceBroker:Security:Management:Roles`):

| Tier / Policy | Default Roles | Allowed Endpoints |
| :--- | :--- | :--- |
| **Always Anonymous** | *(any)* | `GET /health/live`, `GET /health/ready`, `GET /` (static data-free SPA shell), `GET /api/v1/auth/me`, `GET /api/v1/auth/login`, `POST /api/v1/auth/logout` |
| **`Viewer`** (`ServiceBrokerManagementViewer`) | `viewer`, `operator`, `admin` | `GET /api/v1/diagnostics/overview`, `GET /api/v1/subscriptions`, `GET /api/v1/topology/script`, `GET /api/v1/endpoints/{name}/dlq`, `GET /api/v1/scheduled`, `GET /api/v1/recurring`, `GET /openapi/v1.json` |
| **`Operator`** (`ServiceBrokerManagementOperator`) | `operator`, `admin` | All `Viewer` routes + `POST /api/v1/topology/validate`, `POST /api/v1/endpoints/{name}/dlq/replay`, `DELETE /api/v1/endpoints/{name}/dlq`, `DELETE /api/v1/scheduled/{tokenId}`, `POST /api/v1/recurring`, `PUT /api/v1/recurring/{key}`, `POST /api/v1/recurring/{key}/pause`, `POST /api/v1/recurring/{key}/resume`, `POST /api/v1/recurring/{key}/trigger`, `DELETE /api/v1/recurring/{key}`, `DELETE /api/v1/subscriptions` |
| **`Admin`** (`ServiceBrokerManagementAdmin`) | `admin` | All `Operator` routes + `POST /api/v1/admin/cleanup-dialogs` |
| **`PayloadReader`** *(overlay)* | `payload-reader`, `payloadreader`, `admin` | Unredacted payloads and sensitive headers on `GET /api/v1/endpoints/{name}/dlq`, `GET /api/v1/scheduled`, and `GET /api/v1/recurring` (and `PayloadInspectionEnabled` on overview) **only** when `EnablePayloadInspection = true` |

**Capability Discovery & Defense-in-Depth Precedence:**
- `GET /api/v1/auth/me` always returns `200 OK` `ManagementAuthMeDto` with `Cache-Control: no-store` and effective `ManagementCapabilitiesDto` flags (`CanView`, `CanExportTopologyScript`, `CanValidateTopology`, `CanReplayDlq`, `CanPurgeDlq`, `CanCancelScheduled`, `CanDeleteSubscriptions`, `CanCleanupDialogs`, `CanInspectPayloads`, `CanManageRecurringSchedules`) plus optional OIDC `LoginUrl`/`LogoutUrl`.
- Operational flags **always override** granted RBAC roles: `ReadOnlyMode = true` returns `403 Forbidden` for both `Operator` and `Admin` on all mutating routes (while keeping `POST /api/v1/topology/validate` permitted), `AllowAdministrativeDialogCleanup = false` blocks `POST /api/v1/admin/cleanup-dialogs` even for `Admin`, and `EnablePayloadInspection = false` redacts payloads for all roles including `Admin` and `PayloadReader`.
- **Recurring Schedule Origin Isolation (`RecurringScheduleOrigin`):** `Grpc` schedules (code-owned via `IRecurringMessageScheduler`) cannot be modified through `PUT /api/v1/recurring/{key}` (`403 Forbidden`) and do not render an `Edit` button in the WebUI. `Manual` schedules created via `POST /api/v1/recurring` or the WebUI **Create Manual Recurring Schedule** modal cannot be overwritten by gRPC `UpsertRecurringSchedule` (`StatusCode.FailedPrecondition`) or re-created with `POST` (`409 Conflict`). Partial `PUT` updates leave redacted `Payload`/`Headers` untouched whenever omitted (`null`). Operational actions (`Pause`, `Resume`, `Trigger Now`, `Delete`) apply equally to both origins. All mutating recurring endpoints emit structured audit logs (`EventId 6106`, target `recurring:{key}`) with zero payload or header logging.

**Embedded WebUI Security:**
- `GET /` serves `monitoring.html` with `Cache-Control: no-store`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, and a strict startup-computed SHA-256 script-hash `Content-Security-Policy` (`script-src 'self' 'sha256-...'` — zero `'unsafe-inline'` in `script-src`, zero external scripts, and zero inline `onclick`/`onchange` handlers).
- The **Recurring Schedules** tab displays the `Recurring` KPI tile, `Origin` (`gRPC` / `Manual` badge), CRON/timezone/misfire/status columns, a capability-gated **`+ Create Manual Schedule`** button, an **`Edit`** button rendered strictly on `Manual` rows, an accessible Create/Edit modal with client JSON validation and redaction-safe blank-to-preserve edit hints, and live `Pause`/`Resume`/`Trigger Now`/`Delete` controls for both origins.
- In `ApiKey` and `JwtBearer` modes, the SPA stores entered credentials strictly in **`sessionStorage`** (never URL query strings, `localStorage`, or `document.cookie`), bootstraps capabilities from `/api/v1/auth/me`, and hides/disables unauthorized or read-only actions.

---

## Topic Routing, Header Filters & Alternate Endpoints (Schema v6)

Schema v6 (`TopologyModel.CurrentSchemaVersion = 6`, `LibraryVersion = "2.5.0"`) extends Pub/Sub subscriptions and T-SQL native publishing without breaking existing unfiltered rows:

- **`[sb].[Subscriptions]` Schema v6 Columns & PK:**
  - `[BindingKey] NVARCHAR(64) NOT NULL DEFAULT (N'')` — `""` for unfiltered bindings, or a 64-char lowercase SHA-256 hex digest over normalized pattern, match mode, and canonical sorted header filters.
  - `[RoutingKeyPattern] NVARCHAR(256) NULL` — normalized AMQP-style dot-delimited wildcard pattern (`*` / `#`).
  - `[HeaderFiltersJson] NVARCHAR(MAX) NULL` — JSON object of exact-value header filters (max 32 entries).
  - `[MatchAllHeaders] BIT NOT NULL DEFAULT (1)` — `1` for `HeaderMatchMode.All`, `0` for `HeaderMatchMode.Any`.
  - Composite clustered primary key: `PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService], [BindingKey])`.
- **`[sb].[fn_MatchRoutingKey](@Pattern NVARCHAR(256), @RoutingKey NVARCHAR(256)) RETURNS BIT`:** Deterministic, non-recursive, `WITH SCHEMABINDING` scalar function using binary collation (`Latin1_General_100_BIN2`) to match AMQP `*`/`#` patterns identically to `SubscriptionRouteMatcher`. Used directly inside `[sb].[sp_Publish]` alongside SQL Server 2022 `OPENJSON` header evaluation.
- **T-SQL Validation Error `51012` & Lock Timeout `51013`:** Both `[sb].[sp_Send]` and `[sb].[sp_Publish]` throw error `51012` (state `1`) if `@RoutingKey` is non-null/non-empty and violates segment rules (max 255 chars, max 64 segments, `[a-zA-Z0-9_-]` segments only, no wildcards `*`/`#`, no leading/trailing/consecutive dots). `[sb].[sp_Publish]` also acquires a shared transaction-scoped `sys.sp_getapplock` (`@LockOwner = 'Transaction'`, `@DbPrincipal = 'public'`) on `[<schema>].[Subscriptions]:registration` before scanning bindings and releases it immediately via `sys.sp_releaseapplock` after the scan. When called outside a transaction (`@@TRANCOUNT = 0`), it enables `SET XACT_ABORT ON` around a short local transaction and restores the caller's `XACT_ABORT` setting afterward so client command timeouts cleanly roll back and never leak the lock. It throws `51013` if the lock times out.
- **`MaxAlternateRoutingHops` (default `3`, range `1..100`):** Bounds how many times a single message chain may be routed to an alternate endpoint via the `sb-alternate-hops` header before alternate routing stops with `EventId 1015`. Configurable on both `SqlServerTransportOptions` and `TestHarnessOptions`.
- **`SqlServerTransportOptions.BindFrom(IConfiguration section)`:** Standard `IConfiguration.Bind` treats `:` as a section path separator and silently skips URN keys such as `urn:message:orders:order-submitted:v1`. Call `options.BindFrom(configuration.GetSection("ServiceBroker"))` to bind both standard options and URN-keyed `AlternateEndpointsByMessageType` entries.
- **Alternate Endpoint ACL Semantics:** Routing an authorized `Publish` to a broker-configured `AlternateEndpoint` or `AlternateEndpointsByMessageType` fallback does **not** require the publisher principal to hold `AllowSend` on the alternate sink (the fallback is administrator-configured, identical to `DeadLetterEndpoint`). Consuming from the alternate endpoint still enforces `AllowConsume`, and registering filtered `subscription_bindings` continues to enforce `AllowRegisterEndpoint`.

---

## Securing the gRPC Data Plane

Configure `ServiceBroker:Security:Grpc` on `ServiceBroker.Net.Service` to protect the gRPC listener (`:5001`) with `ApiKey` (constant-time SHA-256 verification), `JwtBearer`, or `MutualTls`. **`Mode = None` remains the default** for backward compatibility and emits a startup `Warning` (`EventId 6001`) outside `Development`.

```json
{
  "ServiceBroker": {
    "HttpPort": 5000,
    "GrpcPort": 5001,
    "Security": {
      "Grpc": {
        "Mode": "JwtBearer",
        "RequireTls": true,
        "ImplicitRegisterEndpointForConsumers": true,
        "Tls": {
          "CertificatePath": "/certs/broker.pfx",
          "CertificatePassword": ""
        },
        "JwtBearer": {
          "Authority": "https://login.example.com",
          "Audience": "servicebroker-api",
          "RequireHttpsMetadata": true
        },
        "Policies": [
          {
            "Principal": "checkout-api",
            "AllowSend": ["orders", "payments-*"],
            "AllowPublish": ["urn:message:orders:*"],
            "AllowRequest": ["orders"],
            "AllowScheduleSend": ["orders"],
            "AllowSchedulePublish": ["urn:message:orders:*"],
            "AllowCancelSchedule": true,
            "AllowManageRecurringSchedules": ["orders:*"]
          },
          {
            "Principal": "orders-worker",
            "AllowConsume": ["orders"],
            "AllowPublish": ["urn:message:orders:*"]
          }
        ]
      }
    }
  }
}
```

> **Dual-Port Kubernetes Guidance:** Keep `:5000` (anonymous `/health/live`, `/health/ready`, `/`, `/api/v1/*`) isolated on an internal control-plane network and expose `:5001` as the TLS/mTLS gRPC data plane. TLS and client certificate requirements apply **strictly** to `:5001`, so Kubernetes kubelet probes continue working without client certificates. `MutualTls` mode **requires separate ports** (`GrpcPort != HttpPort`) and fails startup validation otherwise. When `RequireTls` is `true`, cleartext `ApiKey`/`JwtBearer` startup fails validation; when `false`, cleartext mode emits a startup `Warning` (`EventId 6002`).

Once `Mode != None`, authorization is **deny-by-default**: every unary RPC (including `ScheduleMessage`, `CancelScheduledMessage`, and recurring schedule RPCs), `ConsumeStream` handshake, and in-stream `DeliveryAck` downstream send/publish/schedule is authorized against the stream's authenticated principal before SQL execution. Setting `ImplicitRegisterEndpointForConsumers = false` requires explicit `AllowRegisterEndpoint` grants instead of inferring them from `AllowConsume`.

- **Recurring Schedule Dual Authorization (`AllowManageRecurringSchedules`):** `ServiceBroker:Security:Grpc:Policies[i]:AllowManageRecurringSchedules` matches `ScheduleKey` using case-insensitive glob patterns.
  - `PauseRecurringSchedule`, `ResumeRecurringSchedule`, `TriggerRecurringSchedule`, and `DeleteRecurringSchedule` require `AllowManageRecurringSchedules` matching `ScheduleKey`.
  - `UpsertRecurringSchedule` requires **both** `AllowManageRecurringSchedules` matching `ScheduleKey` **and** `AllowScheduleSend` (for the target endpoint) or `AllowSchedulePublish` (for all message type URNs). Denials return generic `PermissionDenied` and increment `servicebroker.authz.denied`.
  - In `.NET Aspire` (`ServiceBroker.Net.Aspire.Hosting`), `WithApiKeyAuth(..., allowAllOperations: true)` automatically configures `AllowManageRecurringSchedules__0 = "*"`.

Configure matching credentials on `ServiceBroker.Net.Client` (credentials require `https://` unless `AllowInsecureCredentials = true`):

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("https://broker.internal:5001");
        opt.UseApiKey(apiKey);                                         // x-sb-api-key header
        // opt.UseBearerTokenProvider(ct => tokenService.GetTokenAsync(ct)); // live per-call JWT rotation
        // opt.UseClientCertificate(clientCert);                       // mTLS (caller-owned cert)
    });
});
```

For production security posture, supported versions, and Cosign / SLSA attestation verification commands, see [SECURITY.md](../SECURITY.md).
