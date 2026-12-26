# Feature 10 Specification & Execution Plan: Temporary / Per-Instance Fan-Out Endpoints

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/10-temporary-fanout-endpoints.md`](../10-temporary-fanout-endpoints.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` (self-consistency validation; no baseline version pinned) remains enabled across all 5 packable packages (`Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`).
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #10 requires **zero** SQL Server version drops (SQL Server 2019, 2022, 2025, and Azure SQL MI all remain supported) because it relies purely on standard `CREATE TABLE`, `CREATE QUEUE`, `CREATE SERVICE`, `RECEIVE`, `END CONVERSATION`, `DROP SERVICE`, `DROP QUEUE`, `sp_getapplock`, and `sys.conversation_endpoints`.
- **SQL Schema Version:** Bumps `TopologyModel.CurrentSchemaVersion` from `2` to **`3`** (`LibraryVersion = "2.2.0"`), adding the 6th framework metadata table `[sb].[TemporaryEndpoints]` with idempotent `AutoCreate` upgrade, `ValidateOnly` verification, `NEW_BROKER` purge, and DBA T-SQL / least-privilege grant script generation.
- **Strict NO `WITH CLEANUP` Rule:** Temporary endpoint teardown and crash-orphan reaping **NEVER** emit or execute `END CONVERSATION ... WITH CLEANUP`. All conversation cleanup uses standard `END CONVERSATION @handle;` with safe deferred drop retries (`State = Draining`). Only `SqlDialogMaintenanceStore.cs` and explicit opt-in administrative endpoints may ever use `WITH CLEANUP`.
- **Wire Protocol:** Strictly additive Protobuf additions in [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto): `RegisterEndpointRequest` fields `10`–`12`, `ConsumeStreamInit` field `6`, and `rpc UnregisterEndpoint (UnregisterEndpointRequest) returns (UnregisterEndpointResponse);`.
- **Legal / Trademark Safety:** Zero third-party broker or framework trademarks in public XML docs, UI strings, README updates, specs, or code comments. Frame all positioning around ServiceBroker.NET's own MIT-licensed architecture.
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), single trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`).

---

## 1. Goal & Scope

Deliver first-class **ephemeral per-instance receive endpoints** so horizontally scaled microservice replicas each receive their own isolated copy of published broadcast events (for example: in-memory cache invalidation, live configuration reload, and local SignalR/WebSocket fan-out), with deterministic bounded slug naming, automatic server-driven lease renewal while connected, graceful zero-leak teardown on shutdown, crash-orphan reaping without `WITH CLEANUP`, strict `ValidateOnly` zero-DDL protection, cardinality-safe OpenTelemetry metrics, Feature #04 ACL + ownership enforcement, full `ServiceBroker.Net.Testing` (`ITestHarness`) parity, and visually separated WebUI visibility.

### In Scope
- **`protos/servicebroker/v1/broker.proto`:**
  - Additive fields on `RegisterEndpointRequest`: `bool is_temporary = 10;`, `int32 orphan_ttl_seconds = 11;`, `bool enable_dead_letter_queue = 12;`.
  - Additive field on `ConsumeStreamInit`: `bool is_temporary = 6;` (prevents a race where reconnecting to an already-reaped temporary endpoint accidentally provisions a durable queue).
  - New `rpc UnregisterEndpoint (UnregisterEndpointRequest) returns (UnregisterEndpointResponse);` with `UnregisterEndpointRequest` and `UnregisterEndpointResponse`.
- **`ServiceBroker.Net.Abstractions`:**
  - `TemporaryEndpointLimitExceededException : ServiceBrokerException`.
  - Additive optional trailing parameters on `EndpointDiagnosticsDto`: `bool IsTemporary = false`, `DateTimeOffset? ExpiresAtUtc = null`, `string? OwnerInstanceId = null`, `bool HasDeadLetterQueue = true`.
  - Bounded-cardinality metric helpers & constants on `ServiceBrokerDiagnostics` (`TemporaryEndpointMetricLabel = "tmp:*"`, `GetMetricDestinationName(string, bool)`, `Tags.ServiceBrokerTemporaryTeardownReason`, `TemporaryTeardownReasons`) and instruments on `ServiceBrokerMetrics` (`servicebroker.temporary_endpoints.active`, `.created`, `.removed`, `.reap_deferred`).
- **`ServiceBroker.Net.Client`:**
  - `ITemporaryEndpointConfigurator : IReceiveEndpointConfigurator` (`TtlAfterDisconnect` default 5m, `EnableDeadLetterQueue` default `false`).
  - Two overloads on `IServiceBrokerClientConfigurator`: `TemporaryEndpoint(string namePrefix, Action<ITemporaryEndpointConfigurator> configure)` and `TemporaryEndpoint(Action<ITemporaryEndpointConfigurator> configure)`.
  - `TemporaryEndpointSlugGenerator` producing deterministic, collision-free, `<= 64`-char `tmp-{prefix}-{instanceHash12}` slugs (SHA-256 truncation for long prefixes), materialized in `BuildSnapshot()` after `BuildAndValidateOptions()`.
  - Full interoperability with Feature #05 (`ConsumerDefinition<T>`, `KillSwitch`, `CircuitBreaker`, `RateLimit`) and Feature #09 (`PublishFaults`).
  - Graceful `UnregisterEndpointAsync` during `ServiceBrokerClientHostedService.StopAsync` (strictly after `ConsumeStream` drains and closes) and on startup failure rollback.
  - Fail-fast on `ValidateOnly` rejection (`FailedPrecondition` -> `ServiceBrokerConfigurationException` + `ClientLogEventIds.TemporaryEndpointValidationRejected = 7003`).
  - Cardinality-safe `MetricEndpointName` (`"tmp:*"`) on all client OTel metrics.
- **`ServiceBroker.Net.Service`:**
  - SQL Schema v3 (`[sb].[TemporaryEndpoints]`, clustered PK + `(State, ExpiresAtUtc)` nonclustered index) in `TopologyModel`, `TopologyScriptGenerator` (idempotent DDL, zero-DDL default least-privilege grants, optional `includeTemporaryEndpointDdlGrants = false` helper, dynamic temporary queue/service create & drop scripts), and `TopologyProvisioner` (`NEW_BROKER` purge).
  - `SqlServerTransportOptions` additions: `AllowTemporaryEndpointDdl` (default `false`), `MaxTemporaryEndpoints` (default `256`), `TemporaryEndpointReaperInterval` (default `30s`), `MaxTemporaryEndpointTtl` (default `1h`).
  - `ITemporaryEndpointStore` / `SqlTemporaryEndpointStore` (`Persistence`), `ITemporaryEndpointManager` / `TemporaryEndpointManager` (`Broker`), and `TemporaryEndpointReaperWorker` (`BackgroundService` using `PeriodicTimer` + `TimeProvider`).
  - 6-step safe teardown & orphan reaping protocol (subscriptions deleted, pooled dialogs retired via `IDialogPool.RetireTargetServiceAsync`, target queues drained & conversations ended via standard `END CONVERSATION` with **zero `WITH CLEANUP`**, `LOCK_TIMEOUT`-bounded `DROP SERVICE`/`DROP QUEUE`, deferred `State = Draining` retry if busy).
  - Server-driven lease renewal while `ConsumeStream` is connected (`PeriodicTimer` + throttled heartbeat renewal).
  - `DeadLetterRouter` support for `HasDeadLetterQueue = false` (skip DLQ write with structured log `EventId 3006`, still honoring Feature #08 `CustomErrorEndpoint` and Feature #09 `PublishFaults`).
  - Feature #04 ACL check on `UnregisterEndpoint` in `BrokerAuthorizationInterceptor` + strict `OwnerPrincipalId` & `OwnerInstanceId` ownership verification on `RegisterEndpoint`, `ConsumeStream`, and `UnregisterEndpoint`.
  - Cardinality-safe `MetricEndpointName` (`"tmp:*"`) across all server OTel metrics.
  - `PipelineDiagnosticsService` enrichment, `DeadLetterManagementService` clean 404/not-found guard for DLQ-less temporary endpoints, and [`WebUi/monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html) Ephemeral KPI, visually separated Ephemeral Fan-Out Endpoints card, `.badge-ephemeral` badge, UTC expiry + remaining TTL, DLQ gating, SVG distinction, zero inline event handlers, and strict SHA-256 script-hash CSP preserved.
- **`ServiceBroker.Net.Testing`:**
  - Full `ITestHarness` parity: `HasRegisteredEndpoint(string)`, `InMemoryBrokerGrpcTransport.UnregisterEndpointAsync`, `InMemoryBrokerState` temporary tracking, graceful teardown, virtual-time (`FakeTimeProvider`) orphan reaping, and `EnableDeadLetterQueue = false` suppression with `PublishFaults` intact.
- **Documentation, SQL E2E, Live Browser E2E & Review:**
  - Dedicated documentation wave updating root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, [`docs/spec/04-service-broker.md`](../../spec/04-service-broker.md), and [`docs/operations-runbook.md`](../../operations-runbook.md).
  - Unit tests, real SQL Server Testcontainers E2E suite (8 scenarios), `ArchitectureGuardTests`, Release build + 5-package `.nupkg` audit, **Live Browser E2E Verification via Chrome DevTools MCP**, and parallel dual read-only review.

### Out of Scope
- Pre-provisioned static temporary endpoint pools (a possible future enhancement for zero-DDL DBA environments; for Feature #10, `ValidateOnly` fails closed unless `AllowTemporaryEndpointDdl = true`).
- Manual admin "force drop temporary endpoint" button in WebUI (temporary endpoints are self-managed by lease renewal, graceful teardown, and orphan reaping).
- Cross-database or multi-tenant virtual-host scoping of temporary endpoints (deferred to Feature #16).

---

## 2. Acceptance Criteria (`AC-1` – `AC-18`)

1. **AC-1 (Client Fluent API & Defaults):** `IServiceBrokerClientConfigurator.TemporaryEndpoint(namePrefix, configure)` and `TemporaryEndpoint(configure)` accept `ITemporaryEndpointConfigurator : IReceiveEndpointConfigurator`, default `TtlAfterDisconnect = 5 min` (valid `[1s, 24h]`), default `EnableDeadLetterQueue = false`, reject duplicate prefixes and invalid TTLs at build time with `ServiceBrokerConfigurationException`, and resolve consumers bound inside `TemporaryEndpoint` without `ConfigureEndpoints()` creating duplicate durable queues.
2. **AC-2 (Deterministic Collision-Free Slug Generation):** `TemporaryEndpointSlugGenerator` sanitizes arbitrary prefixes/app names to `^[a-z0-9][a-z0-9\-_]{0,63}$` prefixed with `tmp-`, appends a deterministic 12-hex-char SHA-256 suffix from `ClientInstanceId`, SHA-256-truncates prefixes exceeding 47 chars without collisions, guarantees SQL queue (`<= 66` chars) and DLQ (`<= 70` chars) names stay well below SQL Server's 128-char identifier limit, and defers slug generation until `BuildSnapshot()` so `UseBrokerService(...)` call order does not matter.
3. **AC-3 (`ConsumerDefinition<T>` & Feature #05/#09 Interop):** Consumers bound inside `TemporaryEndpoint` inherit `ConsumerDefinition<T>` concurrency/retry/resilience/`PublishFaults` defaults unless explicitly overridden on the temporary endpoint configurator, without `ConsumerDefinition<T>.EndpointName` ever clobbering the temporary slug or temporary flags.
4. **AC-4 (Additive Protobuf Contract):** `broker.proto` adds `RegisterEndpointRequest` fields `10`–`12`, `ConsumeStreamInit` field `6`, and `UnregisterEndpoint` RPC without breaking existing durable client/server frames.
5. **AC-5 (SQL Schema v3, Upgrades & Least-Privilege Grants):** `TopologyModel.CurrentSchemaVersion == 3` with `[sb].[TemporaryEndpoints]` in `MetadataTables`. `AutoCreate` upgrades Schema v2 -> v3 idempotently; `ValidateOnly` checks `[sb].[TemporaryEndpoints]` and schema version `3`; `NEW_BROKER` purges `[sb].[TemporaryEndpoints]`; `TopologyScriptGenerator` emits idempotent DDL + zero-DDL runtime grants (`SELECT, INSERT, UPDATE, DELETE` on `[sb].[TemporaryEndpoints]`) by default, and optional minimal DDL grants when `includeTemporaryEndpointDdlGrants = true`.
6. **AC-6 (Durable vs. Temporary Topology Isolation):** Temporary endpoints are never added to `BrokerEngine._currentModel`. `GET /api/v1/topology/script` and `POST /api/v1/topology/validate` never include ephemeral pod queues. Durable/temporary name collisions are rejected with `InvalidArgument`.
7. **AC-7 (3-Replica Fan-Out Delivery):** 3 concurrent client replicas declaring `TemporaryEndpoint("cache-sync", ...)` each get distinct `tmp-cache-sync-{hash}` SQL queues and all 3 receive 100% of published events.
8. **AC-8 (Server-Driven Lease Renewal & Reconnect Recovery):** An idle connected temporary consumer stays alive past `2x TtlAfterDisconnect` because `EndpointReceiveCoordinator` periodically renews `[sb].[TemporaryEndpoints].[ExpiresAtUtc]`. Reconnecting before TTL renews idempotently without losing queued events; reconnecting after reaping cleanly re-registers and recreates the temporary endpoint.
9. **AC-9 (Graceful Shutdown Teardown — Zero `WITH CLEANUP`):** Client `StopAsync()` drains in-flight messages, closes `ConsumeStream`, and calls `UnregisterEndpoint`. Server removes subscriptions immediately, invalidates subscription cache, retires pooled dialogs targeting the temporary service, drains & ends active conversations via standard `END CONVERSATION` (zero `WITH CLEANUP`), drops SQL service/queue (plus DLQ if enabled), and deletes the `[sb].[TemporaryEndpoints]` row.
10. **AC-10 (Crash-Orphan Reaping & Deferred Drop Retry):** `TemporaryEndpointReaperWorker` (`PeriodicTimer` + `TimeProvider`) reaps expired rows (`ExpiresAtUtc <= now`) and retries `State = Draining` rows whose SQL `DROP QUEUE` was previously deferred due to lock contention, removing subscriptions, ending dialogs without `WITH CLEANUP`, dropping SQL objects, and deleting tracking rows with zero leaked subscriptions or `sys.transmission_queue` errors.
11. **AC-11 (`ValidateOnly` Fail-Closed Guardrail & Opt-In):** When `ProvisioningMode` is `ValidateOnly` or `None` and `AllowTemporaryEndpointDdl == false` (default), temporary `RegisterEndpoint` fails closed with gRPC `StatusCode.FailedPrecondition` and an actionable error message, and the client fails fast on `StartAsync` with `ServiceBrokerConfigurationException` (`EventId 7003`). Setting `AllowTemporaryEndpointDdl = true` permits temporary endpoint DDL while preserving durable schema validation.
12. **AC-12 (`MaxTemporaryEndpoints` Cap & Idempotency):** `SqlServerTransportOptions.MaxTemporaryEndpoints` (default `256`) is enforced atomically via `sp_getapplock` counting both `Active` and `Draining` rows. Reaching the cap returns gRPC `StatusCode.ResourceExhausted` (`TemporaryEndpointLimitExceededException`). Re-registering an existing active temporary endpoint by the same owner succeeds idempotently even at the cap.
13. **AC-13 (`EnableDeadLetterQueue = false` Semantics + Feature #08/#09):** When `EnableDeadLetterQueue = false` (default), zero `_dlq` SQL queue/service is created; terminal dead-letter/poison outcomes skip DLQ writes cleanly with `EventId 3006`, still route to a configured Feature #08 `CustomErrorEndpoint` if set, and still publish Feature #09 `Fault<T>` atomically if `PublishFaults = true`. When `EnableDeadLetterQueue = true`, a paired `_dlq` queue/service is provisioned and dropped on teardown/reap.
14. **AC-14 (Feature #04 ACL & Strict Ownership Security):** `RegisterEndpoint`, `ConsumeStream`, and `UnregisterEndpoint` enforce Feature #04 ACLs (compatible with prefix globs such as `AllowConsume: ["tmp-cache-sync-*"]`). Furthermore, `OwnerPrincipalId` (when authenticated) and `OwnerInstanceId` are strictly verified so Principal/Instance B cannot unregister, re-register, or consume from Principal/Instance A's temporary endpoint (`StatusCode.PermissionDenied`, `EventId 7007`).
15. **AC-15 (Cardinality-Safe OTel Metrics & Non-Colliding Logs):** All temporary endpoints emit the bounded destination tag `"tmp:*"` on **every** `ServiceBrokerMetrics` counter, histogram, and updowncounter on both Client and Service (while `Activity` spans and structured logs retain the actual slug). Dedicated temporary metrics (`active`, `created`, `removed` with bounded `reason`, `reap_deferred`) and unused Event IDs (`Service`: `3006`, `7001`–`7009`; `Client`: `7001`–`7003`) are emitted accurately.
16. **AC-16 (Management Diagnostics & WebUI Visual Separation + Strict CSP):** `EndpointDiagnosticsDto` exposes `IsTemporary`, `ExpiresAtUtc`, `OwnerInstanceId`, and `HasDeadLetterQueue`. `DeadLetterManagementService` cleanly rejects DLQ operations on DLQ-less temporary endpoints (`404 Not Found`). `WebUi/monitoring.html` displays `#kpiEphemeral`, a visually separated `#ephemeralEndpointsCard` with `.badge-ephemeral` (`Ephemeral`), Owner Instance, UTC expiry + remaining TTL, disabled DLQ actions when `!hasDeadLetterQueue`, distinct SVG styling, zero inline event handlers, zero console errors, and intact startup SHA-256 script-hash CSP.
17. **AC-17 (`ServiceBroker.Net.Testing` Parity):** `ITestHarness` supports `TemporaryEndpoint(...)`, `HasRegisteredEndpoint(...)`, fan-out delivery, graceful teardown on `StopAsync()`, virtual-time orphan reaping via `FakeTimeProvider`, and `EnableDeadLetterQueue = false` + `PublishFaults = true` with zero SQL/Docker.
18. **AC-18 (Architecture Guards, Packaging, SQL E2E, Live Browser E2E & Dual Review):** `ArchitectureGuardTests` passes with zero DAG or `WITH CLEANUP` violations; Release build + 5 `.nupkg` audit pass; real SQL Server Testcontainers E2E suite (8 scenarios) passes; **Live Browser E2E via Chrome DevTools MCP** passes; parallel `dotnet-reviewer` and `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major).

---

## 3. Architectural Decisions & Trade-Offs (`D1` – `D12`)

### D1. Client API & Deferred SHA-256 Slug Generation
- **Decision:** Add `ITemporaryEndpointConfigurator : IReceiveEndpointConfigurator` (`TimeSpan TtlAfterDisconnect`, `bool EnableDeadLetterQueue`) and two methods on `IServiceBrokerClientConfigurator`:
  - `TemporaryEndpoint(string namePrefix, Action<ITemporaryEndpointConfigurator> configure)`
  - `TemporaryEndpoint(Action<ITemporaryEndpointConfigurator> configure)` (defaults prefix to `ServiceBrokerClientOptions.ApplicationName`).
- **Deferred Materialization:** Store pending temporary endpoint declarations in `ServiceBrokerClientConfigurator` and materialize final slugs in `BuildSnapshot()` **after** `BuildAndValidateOptions()` resolves `ApplicationName` and `ClientInstanceId`, so callers can invoke `TemporaryEndpoint(...)` before or after `UseBrokerService(...)`.
- **Slug Format (`TemporaryEndpointSlugGenerator`):**
  - `instanceHash12` = first 12 lowercase hex chars of `SHA256(clientInstanceId)` (48-bit entropy; deterministic across reconnects for the same client instance).
  - Sanitize raw prefix: `ToLowerInvariant()`, replace non-`[a-z0-9_-]` with `'-'`, collapse repeated `'-'`, trim leading/trailing `'-'`/`'_'`, strip redundant leading `"tmp-"`/`"tmp_"`, fallback `"ep"` if empty.
  - Budget: `64 - len("tmp-") - len("-") - 12 = 47` chars for prefix.
  - If sanitized length `<= 47`: `tmp-{sanitized}-{instanceHash12}`.
  - If `> 47`: `prefixHash8 = SHA256(rawTrimmedLower)[0..8]`, `truncated = sanitized[..38].TrimEnd('-', '_')`, slug = `tmp-{truncated}-{prefixHash8}-{instanceHash12}` (`<= 64` chars, collision-free).
  - Queue name `q_{slug}` is `<= 66` chars; optional DLQ `q_{slug}_dlq` is `<= 70` chars (well under SQL Server's 128-char limit).
- **Trade-off:** Rejecting duplicate `namePrefix` values on the same client (matching `ReceiveEndpoint` duplicate rejection) prevents accidental double-subscriptions within one process; a single client needing two distinct temporary endpoints simply provides two distinct prefixes.

### D2. Additive Protobuf Contract & Dedicated `UnregisterEndpoint` RPC
- **Decision:** Extend `RegisterEndpointRequest` (`is_temporary = 10`, `orphan_ttl_seconds = 11`, `enable_dead_letter_queue = 12`), extend `ConsumeStreamInit` (`is_temporary = 6`), and add `rpc UnregisterEndpoint (UnregisterEndpointRequest) returns (UnregisterEndpointResponse);`.
- **Rationale:**
  1. Proto3 zero-default (`enable_dead_letter_queue = false`) aligns cleanly with temporary endpoints defaulting to no DLQ, while durable endpoints (`is_temporary = false`) ignore field `12` and always provision paired DLQs.
  2. Dedicated `UnregisterEndpoint` runs **after** `ConsumeStream` drains and closes (releasing all `WAITFOR (RECEIVE)` SQL locks on `[sb].[q_tmp_...]`), making immediate `DROP SERVICE`/`DROP QUEUE` succeed on the first try instead of contending with the closing stream.
  3. `ConsumeStreamInit.is_temporary = 6` prevents a race where a client tries to attach `ConsumeStream` to an already-reaped temporary endpoint and `EndpointReceiveCoordinator` accidentally falls through to durable provisioning.

### D3. SQL Server Schema v3 (`[sb].[TemporaryEndpoints]`) & Least-Privilege Grants
- **Decision:** Bump `TopologyModel.CurrentSchemaVersion` to `3` (`LibraryVersion = "2.2.0"`) and add `[sb].[TemporaryEndpoints]` to `FixedMetadataTables`:
  ```sql
  CREATE TABLE [sb].[TemporaryEndpoints] (
      [EndpointName]          NVARCHAR(128) NOT NULL,
      [QueueName]             NVARCHAR(128) NOT NULL,
      [ServiceName]           NVARCHAR(256) NOT NULL,
      [DeadLetterQueueName]   NVARCHAR(128) NULL,
      [DeadLetterServiceName] NVARCHAR(256) NULL,
      [OwnerInstanceId]       NVARCHAR(128) NOT NULL,
      [OwnerPrincipalId]      NVARCHAR(256) NULL,
      [ApplicationName]       NVARCHAR(128) NOT NULL,
      [OrphanTtlSeconds]      INT           NOT NULL,
      [State]                 TINYINT       NOT NULL DEFAULT (0), -- 0 = Active, 1 = Draining
      [CreatedAtUtc]          DATETIME2(3)  NOT NULL,
      [LastHeartbeatUtc]      DATETIME2(3)  NOT NULL,
      [ExpiresAtUtc]          DATETIME2(3)  NOT NULL,
      CONSTRAINT [PK_sb_TemporaryEndpoints] PRIMARY KEY CLUSTERED ([EndpointName])
  );
  CREATE NONCLUSTERED INDEX [IX_sb_TemporaryEndpoints_State_ExpiresAtUtc]
  ON [sb].[TemporaryEndpoints] ([State], [ExpiresAtUtc] ASC)
  INCLUDE ([EndpointName], [QueueName], [ServiceName], [DeadLetterQueueName], [DeadLetterServiceName], [OwnerInstanceId]);
  ```
- **Least-Privilege Grants:** `TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript` adds `GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TemporaryEndpoints] TO [role];` (keeping **zero DDL** by default). An optional parameter `bool includeTemporaryEndpointDdlGrants = false` emits the explicit minimal DDL block (`GRANT CREATE QUEUE`, `GRANT CREATE SERVICE`, `GRANT ALTER ON SCHEMA::[sb]`, `GRANT REFERENCES ON CONTRACT::...`) for DBAs opting into `AllowTemporaryEndpointDdl = true`.

### D4. 6-Step Zero-`WITH CLEANUP` Teardown & Deferred Drop Protocol
- **Decision:** Both graceful `UnregisterEndpoint` and `TemporaryEndpointReaperWorker` execute the exact same idempotent 6-step teardown in `TemporaryEndpointManager.TeardownAsync(...)`:
  1. Mark row `State = Draining (1)` in `[sb].[TemporaryEndpoints]` and evict from the in-memory temporary cache.
  2. Delete all rows for `SubscriberService` from `[sb].[Subscriptions]` via `ISubscriptionRegistry.DeleteSubscriptionsForServiceAsync(...)` and immediately invalidate the local cache.
  3. Retire all pooled initiator dialogs targeting `ServiceName` (and `DeadLetterServiceName` if present) via `IDialogPool.RetireTargetServiceAsync(...)`: evict slots from `DialogPoolManager._slots`, delete matching rows from `[sb].[DialogPool]`, and close each handle via standard `END CONVERSATION @handle;` (ignoring `8426`/`8429`/`8462`).
  4. Drain target queue(s) in bounded non-blocking batches (`RECEIVE TOP (100)` up to 20 batches, `waitTimeoutMs = 0`) plus best-effort `sys.conversation_endpoints` open-handle query (gracefully ignored if `VIEW DATABASE STATE` is denied), ending every distinct handle via standard `END CONVERSATION @handle;` (**zero `WITH CLEANUP`**).
  5. Drop SQL Service(s) and Queue(s) (`DROP SERVICE` before `DROP QUEUE`, primary + optional DLQ) under `SET LOCK_TIMEOUT 3000;` so lock contention with another replica's winding-down `WAITFOR (RECEIVE)` fails fast rather than blocking.
  6. If Step 5 succeeds, `DELETE FROM [sb].[TemporaryEndpoints] WHERE [EndpointName] = @endpointName` and record `servicebroker.temporary_endpoints.removed`. If Step 5 hits a lock timeout or in-use `SqlException` (e.g., error `1222`), leave the row in `State = Draining (1)`, record `servicebroker.temporary_endpoints.reap_deferred`, log `EventId 7003`, and let `TemporaryEndpointReaperWorker` retry cleanly on subsequent ticks.

### D5. Server-Driven Lease Renewal & Multi-Replica Consistency
- **Decision:** While a `ConsumeStream` session is open for a temporary endpoint (`init.IsTemporary == true`), `EndpointReceiveCoordinator` immediately validates/touches the lease and runs a session-scoped `PeriodicTimer` (period = `Clamp(Ttl / 2, 1s, 30s)`, using `TimeProvider`) calling `ITemporaryEndpointManager.RenewLeaseAsync(...)`. Active delivery heartbeats/settlements also piggyback renewal throttled to at most once per `Max(1s, Ttl / 3)`.
- **Rationale:** Idle fan-out subscribers (receiving zero events for hours) never expire while connected, zero extra wire heartbeat frames are required, and `TryResolveActiveEndpointAsync` falls back to SQL `[sb].[TemporaryEndpoints]` so multi-replica `ServiceBroker.Net.Service` behind a load balancer works seamlessly even when `RegisterEndpoint` and `ConsumeStream` hit different replicas.

### D6. `ValidateOnly` Fail-Closed Guardrail & Atomic `MaxTemporaryEndpoints` Cap
- **Decision:** Add to `SqlServerTransportOptions` (validated by `SqlServerTransportOptionsValidator`):
  - `AllowTemporaryEndpointDdl` (`bool`, default `false`): applies when `ProvisioningMode` is `ValidateOnly` or `None` (`AutoCreate` allows temporary DDL automatically). When `false`, throws `TopologyValidationException` (mapped to gRPC `StatusCode.FailedPrecondition`) with an actionable message; client `RegisterEndpointAsync` maps `FailedPrecondition` on temporary endpoints to `ServiceBrokerConfigurationException` so `StartAsync` fails fast (`EventId 7003`).
  - `MaxTemporaryEndpoints` (`int`, default `256`, range `1..4096`): enforced atomically inside `SqlTemporaryEndpointStore.RegisterOrRenewAsync` via `sp_getapplock` (`ServiceBroker.Net:TempEndpoints:{schemaName}`), counting both `Active` and `Draining` rows. Same-owner re-registration is idempotent and bypasses the cap. Exceeding the cap throws `TemporaryEndpointLimitExceededException` -> gRPC `StatusCode.ResourceExhausted`.
  - `TemporaryEndpointReaperInterval` (`TimeSpan`, default `30s`, `>= 1s`).
  - `MaxTemporaryEndpointTtl` (`TimeSpan`, default `1h`, range `1s..24h`; clamps client `orphan_ttl_seconds`).

### D7. `EnableDeadLetterQueue = false` Behavior & Feature #08/#09 Interaction
- **Decision:** Add `bool IsTemporary = false` and `bool HasDeadLetterQueue = true` to `EndpointTopologyModel`.
  - When `HasDeadLetterQueue == false` and **no** Feature #08 `CustomErrorEndpoint` is configured: `DeadLetterRouter.SendToDeadLetterAsync` skips SQL DLQ writes, does not increment `_deadLetteredCount` or DLQ metrics, logs `ServiceBrokerLogEventIds.TemporaryEndpointDeadLetterSkipped` (`EventId 3006`), and returns cleanly so the outer `RECEIVE` transaction commits (removing the message cleanly with zero rollbacks).
  - If Feature #08 `CustomErrorEndpoint` **is** configured on a matching route: routes to the custom error endpoint's paired DLQ as usual.
  - If Feature #09 `PublishFaults = true`: `MessageSettlementProcessor.ProcessDeadLetterAsync` **still** publishes validated `Fault<T>` events atomically on the exact same SQL transaction.
  - Tier 3 `PoisonMessageGuard.QuarantinePoisonMessageAsync` delegates through `DeadLetterRouter.SendToDeadLetterAsync`, so poison messages on DLQ-less temporary endpoints also quarantine/discard cleanly without failing on a non-existent DLQ service.

### D8. Feature #04 gRPC Security & Strict Ownership Verification
- **Decision:** Two-layer enforcement:
  1. **ACL Layer (`BrokerAuthorizationInterceptor`):** `RegisterEndpoint` and `UnregisterEndpoint` authorize `BrokerAclOperation.RegisterEndpoint`; `ConsumeStream` authorizes `BrokerAclOperation.Consume`. With `ImplicitRegisterEndpointForConsumers = true`, a single `AllowConsume: ["tmp-cache-sync-*"]` rule authorizes the entire lifecycle for that prefix without adding new ACL configuration properties.
  2. **Owner Layer (`TemporaryEndpointManager`):** Stores `OwnerPrincipalId` (when authenticated) and `OwnerInstanceId` in `[sb].[TemporaryEndpoints]`.
     - `UnregisterEndpoint` rejects calls where `OwnerPrincipalId` (when authenticated/recorded) OR `OwnerInstanceId` does not match with `BrokerAuthorizationException` (`StatusCode.PermissionDenied`, `EventId 7007`).
     - `RegisterEndpoint` re-registration rejects cross-principal takeover (`PermissionDenied`) and active cross-instance collision (`InvalidArgument`).
     - `ConsumeStream` rejects cross-principal consumption (`PermissionDenied`).

### D9. Cardinality-Safe OTel Metrics & Non-Colliding Log Event IDs
- **Decision:**
  - Every `ServiceBrokerMetrics` call on both Client and Service **MUST** pass `endpoint.MetricEndpointName` (`ServiceBrokerDiagnostics.GetMetricDestinationName(endpointName, isTemporary)` -> `"tmp:*"` when temporary). `Activity` spans and structured logs retain the real `endpointName`.
  - New bounded metrics on `ServiceBrokerMetrics`:
    - `servicebroker.temporary_endpoints.active` (`UpDownCounter<long>`)
    - `servicebroker.temporary_endpoints.created` (`Counter<long>`)
    - `servicebroker.temporary_endpoints.removed` (`Counter<long>`, tag `servicebroker.temporary.reason`: `"unregistered"` | `"reaped"`)
    - `servicebroker.temporary_endpoints.reap_deferred` (`Counter<long>`)
  - New `ServiceBrokerLogEventIds` (`Service`): `3006` and `7001`–`7009`.
  - New `ClientLogEventIds` (`Client`): `7001`–`7003`.

### D10. Management Diagnostics & WebUI Ephemeral Separation (Strict CSP)
- **Decision:**
  - `PipelineDiagnosticsService` merges durable endpoints (`CurrentModel.Endpoints`) with active/draining rows from `ITemporaryEndpointStore.ListAsync(...)`, adds all temporary queue names to `seenQueueNames` so discovered-queue logic never misclassifies them as durable, and sorts durable before temporary.
  - `DeadLetterManagementService` checks `ITemporaryEndpointStore.GetByNameAsync(...)` and returns a clean `ManagementResourceNotFoundException` (`404 Not Found`) when targeting a temporary endpoint with `HasDeadLetterQueue == false`.
  - [`WebUi/monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html):
    - Adds `#kpiEphemeral` KPI card.
    - Renders durable endpoints in `#endpointsBody`, and renders temporary endpoints in a visually separated **Ephemeral Fan-Out Endpoints** card (`#ephemeralEndpointsCard` / `#ephemeralEndpointsBody`) displaying an `Ephemeral` badge (`.badge-ephemeral`), Owner Instance, Status, Queue, Depth, UTC expiry + remaining TTL, DLQ status (`Disabled` when `!hasDeadLetterQueue`), and gated `Inspect DLQ` button.
    - Excludes DLQ-less temporary endpoints from `#dlqEndpointSelect`.
    - Differentiates temporary endpoints in `renderPipelineSvg` (violet dashed stroke, `[Ephemeral]` label, muted `No DLQ` node when `!hasDeadLetterQueue`).
    - Zero inline event handlers, single `<script>` tag, all dynamic values escaped via `esc(...)` — [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) startup SHA-256 script-hash CSP remains 100% strict.

### D11. `ServiceBroker.Net.Testing` (`ITestHarness`) Parity
- **Decision:** Add `bool HasRegisteredEndpoint(string endpointName);` to `ITestHarness` (implemented by `ServiceBrokerTestHarness` -> `InMemoryBrokerState`). Support temporary registration, `UnregisterEndpointAsync`, virtual-time orphan reaping via `TimeProvider.CreateTimer` when a temporary stream detaches without unregistering (plus lazy expiry check on publish/inspection), and `EnableDeadLetterQueue = false` suppression with `PublishFaults` preserved.

### D12. Clean Topology Isolation & Zero Namespace DAG Changes
- **Decision:** Keep durable endpoints exclusively in `BrokerEngine._currentModel` and temporary endpoints exclusively in `ITemporaryEndpointManager` + `ITemporaryEndpointStore`. Every new type fits existing namespaces in `Abstractions`, `Client`, `Service`, and `Testing` — **zero new namespaces and zero DAG edge changes** in `ArchitectureGuardTests`.

---

## 4. Configuration & Usage Examples

```csharp
// Client registration (ServiceBroker.Net.Client)
builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseGrpc("https://localhost:5001");

    // Per-instance fan-out endpoint (each running replica receives every broadcast event)
    bus.TemporaryEndpoint("cache-sync", ep =>
    {
        ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2);
        ep.EnableDeadLetterQueue = false; // Default: false for transient fan-out
        ep.PublishFaults = false;
        ep.AddConsumer<CacheInvalidatedConsumer>();
    });
});
```

```json
{
  "ServiceBroker": {
    "SqlServer": {
      "ProvisioningMode": "ValidateOnly",
      "AllowTemporaryEndpointDdl": true,
      "MaxTemporaryEndpoints": 256,
      "TemporaryEndpointReaperInterval": "00:00:30",
      "MaxTemporaryEndpointTtl": "01:00:00"
    },
    "Security": {
      "Grpc": {
        "ImplicitRegisterEndpointForConsumers": true,
        "Acls": [
          {
            "Principal": "catalog-api",
            "AllowConsume": ["tmp-cache-sync-*"]
          }
        ]
      }
    }
  }
}
```

---

## 5. Public Contracts, Protobuf, DI Lifetimes, Event IDs, Metrics & Namespace DAG

### `protos/servicebroker/v1/broker.proto`
- `BrokerService`: add `rpc UnregisterEndpoint (UnregisterEndpointRequest) returns (UnregisterEndpointResponse);`
- `RegisterEndpointRequest`: add `bool is_temporary = 10;`, `int32 orphan_ttl_seconds = 11;`, `bool enable_dead_letter_queue = 12;`
- `ConsumeStreamInit`: add `bool is_temporary = 6;`
- New messages:
  ```protobuf
  message UnregisterEndpointRequest {
    string client_instance_id = 1;
    string endpoint_name = 2;
  }

  message UnregisterEndpointResponse {
    bool unregistered = 1;
    bool deferred_drop = 2;
  }
  ```

### `ServiceBroker.Net.Abstractions`, `Client` & `Testing` Public Additions
- `TemporaryEndpointLimitExceededException : ServiceBrokerException` (`EndpointName`, `MaxTemporaryEndpoints`)
- `EndpointDiagnosticsDto`: optional trailing `bool IsTemporary = false`, `DateTimeOffset? ExpiresAtUtc = null`, `string? OwnerInstanceId = null`, `bool HasDeadLetterQueue = true`
- `ServiceBrokerDiagnostics`: `TemporaryEndpointMetricLabel = "tmp:*"`, `GetMetricDestinationName(string, bool)`, `Tags.ServiceBrokerTemporaryTeardownReason`, `TemporaryTeardownReasons` (`Unregistered = "unregistered"`, `Reaped = "reaped"`)
- `ServiceBrokerMetrics`: `servicebroker.temporary_endpoints.active`, `.created`, `.removed`, `.reap_deferred`
- `ITemporaryEndpointConfigurator : IReceiveEndpointConfigurator` (`TimeSpan TtlAfterDisconnect`, `bool EnableDeadLetterQueue`)
- `IServiceBrokerClientConfigurator`: `TemporaryEndpoint(string namePrefix, Action<ITemporaryEndpointConfigurator> configure)` and `TemporaryEndpoint(Action<ITemporaryEndpointConfigurator> configure)`
- `ITestHarness`: `bool HasRegisteredEndpoint(string endpointName);`

### `ServiceBroker.Net.Service` DI Lifetimes
| Service | Lifetime | Namespace |
| :--- | :--- | :--- |
| `ITemporaryEndpointStore` (`SqlTemporaryEndpointStore`) | `Singleton` | `Persistence` |
| `ITemporaryEndpointManager` (`TemporaryEndpointManager`) | `Singleton` | `Broker` |
| `TemporaryEndpointReaperWorker` (`IHostedService`) | `Singleton` | `Broker` |

### Log Event IDs
- **Service (`ServiceBrokerLogEventIds`):**
  - `TemporaryEndpointDeadLetterSkipped = 3006` (`Information`)
  - `TemporaryEndpointRegistered = 7001` (`Information`)
  - `TemporaryEndpointUnregistered = 7002` (`Information`)
  - `TemporaryEndpointDropDeferred = 7003` (`Warning`)
  - `TemporaryEndpointOrphanReaped = 7004` (`Information`)
  - `TemporaryEndpointReaperTransientOutage = 7005` (`Warning`)
  - `TemporaryEndpointReaperRecovered = 7006` (`Information`)
  - `TemporaryEndpointOwnershipDenied = 7007` (`Warning`)
  - `TemporaryEndpointLimitReached = 7008` (`Warning`)
  - `TemporaryEndpointDdlRejected = 7009` (`Warning`)
- **Client (`ClientLogEventIds`):**
  - `TemporaryEndpointUnregistered = 7001` (`Information`)
  - `TemporaryEndpointUnregisterFailed = 7002` (`Warning`)
  - `TemporaryEndpointValidationRejected = 7003` (`Error`)

### Namespace DAG
Zero new namespaces and zero DAG edge changes in `ArchitectureGuardTests`.

---

## 6. Execution Rules, 6-Wave Plan & Risk Matrix

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–5 execute sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (plus `dotnet pack` in Wave 1, markdown/LF/trademark checks in Wave 4, and SQL integration tests in Wave 5).
3. **Final Gate, Live Browser E2E & Parallel Dual Review (Wave 6):** Release build + all-5 `.nupkg` validation audit, Release unit + SQL integration tests, **Live Browser E2E Verification via Chrome DevTools MCP** (headed/visible Chrome, `take_screenshot` without `filePath`, zero Playwright), parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure.
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-proto-abstractions-client-and-testing.md`](./wave-1-proto-abstractions-client-and-testing.md) | `dotnet-implementer` (sequential) | `broker.proto`, `Abstractions`, `Client` (`ITemporaryEndpointConfigurator`, slug generator, graceful unregister, `ValidateOnly` fail-fast, `"tmp:*"` metrics), `Testing` (`ITestHarness` parity + virtual-time reaping), `TemporaryEndpointClientUnitTests`. | Format + Build + Pack (`Abstractions`, `Client`, `Testing`) + Unit |
| **Wave 2** | [`wave-2-service-topology-store-manager-and-reaper.md`](./wave-2-service-topology-store-manager-and-reaper.md) | `dotnet-implementer` (sequential) | Schema v3 `[sb].[TemporaryEndpoints]`, `SqlServerTransportOptions`, `SqlTemporaryEndpointStore`, `TemporaryEndpointManager` (6-step zero-`WITH CLEANUP` teardown, cap, ACL + owner checks), `TemporaryEndpointReaperWorker`, lease renewal, DLQ-less skip, `BrokerGrpcService`, `TemporaryEndpointServiceUnitTests`. | Format + Build + Unit |
| **Wave 3** | [`wave-3-management-diagnostics-and-webui.md`](./wave-3-management-diagnostics-and-webui.md) | `dotnet-implementer` (sequential) | `PipelineDiagnosticsService`, `DeadLetterManagementService` DLQ-less 404 guard, `WebUi/monitoring.html` (`#kpiEphemeral`, separated Ephemeral card, `.badge-ephemeral`, TTL, DLQ gating, SVG, strict CSP), `TemporaryEndpointManagementAndWebUiUnitTests`. | Format + Build + Unit |
| **Wave 4** | [`wave-4-documentation-and-readme-updates.md`](./wave-4-documentation-and-readme-updates.md) | `dotnet-implementer` (sequential) | Update root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, `docs/spec/04-service-broker.md`, and `docs/operations-runbook.md` (zero trademarks, pure LF). | LF/BOM/Trademark/Link check + Format + Build |
| **Wave 5** | [`wave-5-sql-integration-tests-and-architecture-guards.md`](./wave-5-sql-integration-tests-and-architecture-guards.md) | `dotnet-implementer` (sequential) | Real SQL Server Testcontainers `TemporaryEndpointsSqlIntegrationTests` (8 scenarios) + `ArchitectureGuardTests` & regression checks. | Format + Build + Unit + SQL Integration |
| **Wave 6** | [`wave-6-release-gate-live-browser-e2e-and-dual-review.md`](./wave-6-release-gate-live-browser-e2e-and-dual-review.md) | Gate + Chrome DevTools MCP + Dual Reviewers (read-only) | Release gate + all-5 `.nupkg` audit, **Live Browser E2E via Chrome DevTools MCP**, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (max 3 fix rounds), status closure. | Full Release Gate + Live Browser E2E + Dual `PASS` |

### Key Risks & Mitigations
| Risk | Mitigation |
| :--- | :--- |
| Unbounded OTel metric cardinality from ephemeral `tmp-*` names | Every `ServiceBrokerMetrics` call on Client and Service uses `endpoint.MetricEndpointName` (`"tmp:*"`); real slugs remain in `Activity` spans and structured logs only. |
| SQL `DROP QUEUE` blocking on concurrent `WAITFOR (RECEIVE)` | Graceful teardown calls `UnregisterEndpoint` strictly **after** `ConsumeStream` closes; `DROP SERVICE`/`DROP QUEUE` runs under `SET LOCK_TIMEOUT 3000;`; busy drops remain `State = Draining` and retry on the next reaper tick. |
| Runaway crash-looping pod exhausting SQL catalog objects | `sp_getapplock`-serialized `MaxTemporaryEndpoints` cap (default `256`, counting both `Active` and `Draining` rows); same-owner renewal remains idempotent even at the cap. |
| `END CONVERSATION WITH CLEANUP` corrupting broker dialogs | Strictly forbidden in teardown and orphan reaping; standard `END CONVERSATION @handle;` only (verified by `ArchitectureGuardTests`). |
| Race between reconnecting client and reaper | `ConsumeStreamInit.is_temporary = 6` prevents accidental durable provisioning on a reaped endpoint; client cleanly re-registers and recreates the temporary endpoint on reconnect. |
| Cross-replica or cross-principal hijacking of temporary endpoints | `OwnerPrincipalId` (when authenticated) and `OwnerInstanceId` enforced on `RegisterEndpoint`, `ConsumeStream`, and `UnregisterEndpoint` (`PermissionDenied`, `EventId 7007`). |
| `TableExistsSql` reference-count test regression | `ServiceComplexityAndManagementApiUnitTests.cs:646` asserts `TableExistsSql` reference count equals `3`; Wave 2 must not duplicate `TableExistsSql` references. |
