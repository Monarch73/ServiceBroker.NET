# 10 — Temporary / Per-Instance Fan-Out Endpoints [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented and verified (`docs/fullfeature/10/README.md`). |
| **Priority** | **#10** (`v2.2` Security & Core Parity) |
| **Estimated Adoption Multiplier** | **7.5 / 10** — Essential pattern for horizontally scaled microservices needing every replica to receive broadcast events (in-memory cache invalidation, config reload, live SignalR/WebSocket fan-out). |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service` (`Topology`, `Persistence`, `Broker`, `Grpc`). |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (additive configuration method & proto fields; reuses existing dynamic reply queue lifecycle pattern). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

In RabbitMQ + MassTransit, teams regularly declare `Temporary = true` (exclusive, auto-delete) queues so each running pod gets its own queue bound to an exchange — ensuring **every** replica receives a copy of events like `CacheInvalidated` or `FeatureFlagsChanged`, and the queue disappears automatically when the pod shuts down.

Today, `ServiceBroker.Net.Service` only creates ephemeral per-instance queues for internal Request/Response replies (`IDynamicReplyTopologyStore` + `ReplyEndpointManager`). Application receive endpoints are always durable/shared across replicas.

---

## 2. Architecture & SQL Service Broker Design

Reuse and generalize the existing dynamic topology pattern (`IDynamicReplyTopologyStore` + `TopologyProvisioner`) rather than inventing a new mechanism:

1. **Client Declaration (`InstanceFanOutEndpoint` / `TemporaryEndpoint`):**
   - Generates a deterministic-prefix unique slug: `tmp-{appName}-{shortInstanceId}` (sanitized to valid SQL identifier bounds).
   - Marks `IsTemporary = true` on `RegisterEndpointRequest` (additive proto field `bool is_temporary = 10;` + `int32 orphan_ttl_seconds = 11;`).
2. **Service Lifecycle & Lease-Based Cleanup:**
   - Track active temporary endpoints in `[sb].[TemporaryEndpoints]` (`EndpointName PK`, `QueueName`, `ServiceName`, `OwnerInstanceId`, `LastHeartbeatUtc`, `ExpiresAtUtc`).
   - Provision `[sb].[q_{name}]` + service + subscriptions on `RegisterEndpoint` (no DLQ required by default for transient fan-out, configurable).
   - Refresh `LastHeartbeatUtc` automatically while the client's `ConsumeStream` is connected (and via periodic heartbeat).
   - **Graceful Shutdown:** On client disconnect / `DrainRequest`, unsubscribe immediately and drop the temporary queue/service cleanly after draining active dialogs.
   - **Crash / Orphan Reaping:** A lightweight periodic cleanup pass inside `InitiatorBusCleanerWorker` (or dedicated reaper) finds rows where `ExpiresAtUtc < SYSUTCDATETIME()`, removes their subscriptions, ends remaining dialogs cleanly (`END CONVERSATION`, **no** `WITH CLEANUP`), and drops the orphaned SQL queue/service.
3. **`ValidateOnly` / Zero-DDL Production Mode:**
   - Clearly fail-fast on `is_temporary = true` when `ProvisioningMode == ValidateOnly` unless `AllowTemporaryEndpointDdl = true` (explicit opt-in) or a pre-provisioned pool is configured — preserving strict zero-DDL guarantees for DBA-governed production databases!

---

## 3. Public API Design

- Extension method on `IServiceBrokerClientConfigurator`:
  - `TemporaryEndpoint(string namePrefix, Action<IReceiveEndpointConfigurator> configure)`
  - Options: `TtlAfterDisconnect` (default 5 minutes), `EnableDeadLetterQueue` (default `false`).
- Additive proto fields on `RegisterEndpointRequest`:
  - `bool is_temporary = 10;`
  - `int32 orphan_ttl_seconds = 11;`
- Management API visibility:
  - Flag `IsTemporary = true` and `ExpiresAtUtc` on `EndpointDiagnosticsDto` so WebUI displays ephemeral replica endpoints cleanly (and visually separates them from durable queues).

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Protobuf & Config:**
   - Add additive fields to `RegisterEndpointRequest` (`broker.proto`) and `EndpointDiagnosticsDto` (`Abstractions`).
   - Add `TemporaryEndpoint(...)` extension on `IServiceBrokerClientConfigurator`.
2. **Wave 2 — Topology Store & Orphan Reaper (`Service`):**
   - Add `[sb].[TemporaryEndpoints]` DDL/validation/grants in `TopologyProvisioner` & `TopologyScriptGenerator`.
   - Generalize `IDynamicReplyTopologyStore` helpers into `ITemporaryEndpointStore` / `SqlTemporaryEndpointStore` (`Persistence`).
   - Wire heartbeat renewal, graceful teardown, and expired-orphan reaping (strictly ending dialogs without `WITH CLEANUP`).
3. **Wave 3 — `ValidateOnly` Guardrail & WebUI Badge:**
   - Enforce `AllowTemporaryEndpointDdl` check and add ephemeral badge in `WebUi/monitoring.html`.
4. **Wave 4 — Tests & Review:**
   - Unit + SQL Server integration tests with 3 concurrent client replicas verifying fan-out delivery, graceful teardown, crash-orphan reaping, and `ValidateOnly` rejection.

---

## 5. Risks & Guardrails

- **DDL Blast Radius:** Enforce `MaxTemporaryEndpoints` cap (e.g., `256`) so a runaway crash-looping pod cannot exhaust SQL Server catalog objects.
- **No `WITH CLEANUP`:** Teardown must close dialogs gracefully via standard `END CONVERSATION`; handle `sys.conversation_endpoints` draining before `DROP QUEUE`.
- **SQL Identifier Length:** Truncate/hash long `appName` values so queue/service names stay well under SQL Server's 128-character identifier limit.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Slug sanitization & max-length hashing, `ValidateOnly` rejects temporary endpoints unless explicitly opted in, `MaxTemporaryEndpoints` cap enforced. |
| **Integration (SQL Server)** | 3 replicas registering `TemporaryEndpoint("cache-sync", ...)` all receive 100% of published `CacheInvalidated` events; graceful stop removes queue + subscription; simulated crash orphan is reaped after TTL expires with zero leaked subscriptions. |
