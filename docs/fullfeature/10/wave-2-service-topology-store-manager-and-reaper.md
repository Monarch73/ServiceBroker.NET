# Wave 2 — Service Topology Schema v3, Store, Manager, Reaper & gRPC

## Goal

Implement full SQL Server Schema v3 persistence, 6-step zero-`WITH CLEANUP` teardown and orphan reaping, `ValidateOnly` fail-closed DDL protection, `sp_getapplock`-serialized `MaxTemporaryEndpoints` cap, server-driven lease renewal, DLQ-less delivery semantics (preserving Feature #08 and Feature #09), Feature #04 ACL + strict ownership verification, and cardinality-safe server-side OTel metrics in `ServiceBroker.Net.Service`.

> **Critical Guardrail — Zero `WITH CLEANUP`:** Neither `SqlTemporaryEndpointStore`, `TemporaryEndpointManager`, `TemporaryEndpointReaperWorker`, nor any dialog helper called by them may ever execute `END CONVERSATION ... WITH CLEANUP`. Always use standard `END CONVERSATION @handle;`.
>
> **Critical Guardrail — Existing Test:** `ServiceComplexityAndManagementApiUnitTests.cs:646` asserts that `TableExistsSql` appears exactly `3` times in `TopologyProvisioner.cs`. Do **not** add extra references to `TableExistsSql`.

---

## 1. New Files in `ServiceBroker.Net.Service` (9)

### `Persistence/` (6 New)
1. **`src/ServiceBroker.Net.Service/Persistence/TemporaryEndpointState.cs`**
   - `internal enum TemporaryEndpointState : byte { Active = 0, Draining = 1 }`
2. **`src/ServiceBroker.Net.Service/Persistence/TemporaryEndpointRecord.cs`**
   - `public sealed record TemporaryEndpointRecord(...)` matching all columns of `[sb].[TemporaryEndpoints]`.
3. **`src/ServiceBroker.Net.Service/Persistence/TemporaryEndpointRegistrationOutcome.cs`**
   - `internal enum TemporaryEndpointRegistrationOutcome { Created, Renewed, LimitExceeded, OwnershipConflict, DrainingConflict }`
4. **`src/ServiceBroker.Net.Service/Persistence/TemporaryEndpointRegistrationResult.cs`**
   - `internal sealed record TemporaryEndpointRegistrationResult(...)` carrying `Outcome`, optional `TemporaryEndpointRecord`, and optional conflict detail.
5. **`src/ServiceBroker.Net.Service/Persistence/ITemporaryEndpointStore.cs`**
   - `public interface ITemporaryEndpointStore` with `RegisterOrRenewAsync`, `TryRenewLeaseAsync`, `MarkDrainingAsync`, `DeleteAsync`, `GetByNameAsync`, `ListAsync`, `ListExpiredOrDrainingAsync`, `ExecuteProvisioningStatementsAsync`, `DrainAndEndConversationsAsync` (strictly standard `END CONVERSATION`), and `TryDropObjectsAsync` (`SET LOCK_TIMEOUT 3000;`, returns `false` on lock timeout/in-use error).
6. **`src/ServiceBroker.Net.Service/Persistence/SqlTemporaryEndpointStore.cs`**
   - `internal sealed class SqlTemporaryEndpointStore : ITemporaryEndpointStore`
   - Atomic `RegisterOrRenewAsync` acquires `sp_getapplock` (`ServiceBroker.Net:TempEndpoints:{schemaName}`) before checking existing row ownership, counting `Active` + `Draining` rows against `MaxTemporaryEndpoints`, and inserting/renewing. Same-owner renewal succeeds idempotently even at the cap.
   - `DrainAndEndConversationsAsync` runs bounded non-blocking `RECEIVE TOP (100)` (up to 20 batches, `waitTimeoutMs = 0`) plus best-effort `sys.conversation_endpoints` open-handle query (gracefully ignored if `VIEW DATABASE STATE` is denied), ending every distinct handle via standard `END CONVERSATION @handle;` (zero `WITH CLEANUP`).
   - `TryDropObjectsAsync` executes `SET LOCK_TIMEOUT 3000;`, runs `DROP SERVICE` before `DROP QUEUE` (primary + optional DLQ), and returns `false` on lock timeout (`SqlErrorNumbers.LockRequestTimeout = 1222`) or in-use errors so the reaper can retry later.

### `Broker/` (3 New)
7. **`src/ServiceBroker.Net.Service/Broker/ITemporaryEndpointManager.cs`**
   - `internal interface ITemporaryEndpointManager` exposing `RegisterAsync`, `UnregisterAsync`, `TryResolveActiveEndpointAsync`, `RenewLeaseAsync`, and `ReapExpiredAndDrainingAsync`.
8. **`src/ServiceBroker.Net.Service/Broker/TemporaryEndpointManager.cs`**
   - `internal sealed partial class TemporaryEndpointManager : ITemporaryEndpointManager`
   - Enforces `AllowTemporaryEndpointDdl` when `ProvisioningMode` is `ValidateOnly` or `None` (`EventId 7009`, `TopologyValidationException` -> gRPC `StatusCode.FailedPrecondition`).
   - Rejects durable/temporary name collisions against `BrokerEngine._currentModel` (`InvalidArgument`).
   - Enforces strict `OwnerPrincipalId` (when authenticated) and `OwnerInstanceId` checks (`EventId 7007`, `BrokerAuthorizationException` -> `PermissionDenied`).
   - Clamps client `orphan_ttl_seconds` to `SqlServerTransportOptions.MaxTemporaryEndpointTtl`.
   - Executes the unified idempotent **6-step zero-`WITH CLEANUP` teardown**:
     1. Mark row `State = Draining (1)` and evict from in-memory temporary cache.
     2. Delete all rows for `SubscriberService` via `ISubscriptionRegistry.DeleteSubscriptionsForServiceAsync(...)` and invalidate local cache.
     3. Retire pooled initiator dialogs targeting `ServiceName` (and `DeadLetterServiceName` if present) via `IDialogPool.RetireTargetServiceAsync(...)`.
     4. Call `DrainAndEndConversationsAsync` (zero `WITH CLEANUP`).
     5. Call `TryDropObjectsAsync` (`SET LOCK_TIMEOUT 3000;`).
     6. If Step 5 succeeds, delete `[sb].[TemporaryEndpoints]` row and record `servicebroker.temporary_endpoints.removed` (`"unregistered"` or `"reaped"`); if deferred, leave `State = Draining`, record `servicebroker.temporary_endpoints.reap_deferred`, and log `EventId 7003`.
9. **`src/ServiceBroker.Net.Service/Broker/TemporaryEndpointReaperWorker.cs`**
   - `public sealed partial class TemporaryEndpointReaperWorker : BackgroundService`
   - Uses `PeriodicTimer` (interval = `SqlServerTransportOptions.TemporaryEndpointReaperInterval`) and `TimeProvider`.
   - Calls `ITemporaryEndpointManager.ReapExpiredAndDrainingAsync` each tick, logging `7004` per reaped orphan, `7005` on transient SQL outage, and `7006` on recovery.

---

## 2. Modified Files in `ServiceBroker.Net.Service` (22)

### Configuration & Infrastructure
- **`Configuration/ServiceBrokerServiceDefaults.cs`:** `DefaultMaxTemporaryEndpoints = 256`, `MinMaxTemporaryEndpoints = 1`, `MaxAllowedTemporaryEndpoints = 4096`, `DefaultTemporaryEndpointReaperInterval = 30s`, `DefaultMaxTemporaryEndpointTtl = 1h`, `DefaultTemporaryEndpointTtlSeconds = 300`.
- **`Configuration/SqlServerTransportOptions.cs`:** Add `AllowTemporaryEndpointDdl` (default `false`), `MaxTemporaryEndpoints` (default `256`), `TemporaryEndpointReaperInterval` (default `30s`), `MaxTemporaryEndpointTtl` (default `1h`).
- **`Configuration/SqlServerTransportOptionsValidator.cs`:** Validate ranges for the 4 new options.
- **`Infrastructure/ServiceBrokerLogEventIds.cs`:** Add `TemporaryEndpointDeadLetterSkipped = 3006`, `TemporaryEndpointRegistered = 7001`, `TemporaryEndpointUnregistered = 7002`, `TemporaryEndpointDropDeferred = 7003`, `TemporaryEndpointOrphanReaped = 7004`, `TemporaryEndpointReaperTransientOutage = 7005`, `TemporaryEndpointReaperRecovered = 7006`, `TemporaryEndpointOwnershipDenied = 7007`, `TemporaryEndpointLimitReached = 7008`, `TemporaryEndpointDdlRejected = 7009`.
- **`Infrastructure/SqlErrorNumbers.cs`:** Add `LockRequestTimeout = 1222`.

### Topology (Schema v2 -> v3)
- **`Topology/EndpointTopologyModel.cs`:** Add `bool IsTemporary = false`, `bool HasDeadLetterQueue = true`, and computed `string MetricEndpointName`.
- **`Topology/TopologyModel.cs`:**
  - Bump `CurrentSchemaVersion = 3`, `LibraryVersion = "2.2.0"`, update `CurrentSchemaDescription`.
  - Add `TemporaryEndpointsTableName = "TemporaryEndpoints"` and append to `FixedMetadataTables`.
  - Add `BuildTemporaryEndpointModel(...)` (does **not** mutate durable `Endpoints`).
- **`Topology/TopologyScriptGenerator.cs`:**
  - Add `BuildTemporaryEndpointsTableSql(string schemaName)` matching the DDL + `IX_sb_TemporaryEndpoints_State_ExpiresAtUtc` index:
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
        [State]                 TINYINT       NOT NULL DEFAULT (0),
        [CreatedAtUtc]          DATETIME2(3)  NOT NULL,
        [LastHeartbeatUtc]      DATETIME2(3)  NOT NULL,
        [ExpiresAtUtc]          DATETIME2(3)  NOT NULL,
        CONSTRAINT [PK_sb_TemporaryEndpoints] PRIMARY KEY CLUSTERED ([EndpointName])
    );
    CREATE NONCLUSTERED INDEX [IX_sb_TemporaryEndpoints_State_ExpiresAtUtc]
    ON [sb].[TemporaryEndpoints] ([State], [ExpiresAtUtc] ASC)
    INCLUDE ([EndpointName], [QueueName], [ServiceName], [DeadLetterQueueName], [DeadLetterServiceName], [OwnerInstanceId]);
    ```
  - Include idempotent `[sb].[TemporaryEndpoints]` creation in `GenerateProvisioningStatements`.
  - Add `GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TemporaryEndpoints] TO [role];` in `GenerateLeastPrivilegeGrantScript` plus optional `bool includeTemporaryEndpointDdlGrants = false` emitting minimal DDL grants (`CREATE QUEUE`, `CREATE SERVICE`, `ALTER ON SCHEMA::[sb]`, `REFERENCES ON CONTRACT::...`).
  - Add `GenerateTemporaryEndpointCreateStatements(...)` and `GenerateTemporaryEndpointDropStatement(...)`.
- **`Topology/TopologyProvisioner.cs`:** Purge `[sb].[TemporaryEndpoints]` in `PurgeBrokerStateTablesAsync` (`NEW_BROKER` path). Do **not** add new `TableExistsSql` references.

### Persistence & Broker
- **`Persistence/ISubscriptionStore.cs` & `Persistence/SqlSubscriptionStore.cs`:** Add `DeleteSubscriptionsForServiceAsync`.
- **`Persistence/IDialogPoolStore.cs` & `Persistence/SqlDialogPoolStore.cs`:** Add `DeleteByTargetAndReturnHandlesAsync`.
- **`Broker/ISubscriptionRegistry.cs` & `Broker/SubscriptionRegistry.cs`:** Add `DeleteSubscriptionsForServiceAsync` (invalidating local cache immediately).
- **`Broker/IDialogPool.cs` & `Broker/DialogPoolManager.cs`:** Add `RetireTargetServiceAsync` (evict slots, delete rows, close handles via standard `END CONVERSATION`, ignoring `8426`/`8429`/`8462`).
- **`Broker/ConsumeSessionInit.cs`:** Add `bool IsTemporary = false`.
- **`Broker/DeadLetterRouter.cs`:** When `!endpoint.HasDeadLetterQueue && customDeadLetterEndpoint is null`, skip SQL DLQ write, do not increment `_deadLetteredCount` or DLQ metrics, log `EventId 3006`, and return cleanly so the outer `RECEIVE` tx commits (Feature #08 `CustomErrorEndpoint` and Feature #09 `PublishFaults` remain intact). Pass `endpoint.MetricEndpointName` to metrics.
- **`Broker/EndpointReceiveCoordinator.cs`:**
  - When `init.IsTemporary == true`, resolve exclusively via `ITemporaryEndpointManager.TryResolveActiveEndpointAsync` (SQL fallback for multi-replica load balancing) and enforce ownership — never fall through to durable provisioning.
  - Run session-scoped `PeriodicTimer` (period = `Clamp(Ttl / 2, 1s, 30s)`, using `TimeProvider`) calling `RenewLeaseAsync`, plus throttled heartbeat/settlement renewal (`Max(1s, Ttl / 3)`).
  - Pass `endpoint.MetricEndpointName` to all `ServiceBrokerMetrics` calls.
- **`Broker/ReceivePipelineState.cs`, `Broker/EndpointReceiveWorker.cs`, `Broker/MessageSettlementProcessor.cs`:** Pass `endpoint.MetricEndpointName` to all `ServiceBrokerMetrics` calls.

### gRPC & Composition Root
- **`Grpc/GrpcConsumeStreamSession.cs`:** Map `wireInit.IsTemporary` into `ConsumeSessionInit`.
- **`Grpc/BrokerAuthorizationInterceptor.cs`:** Authorize `UnregisterEndpointRequest` with `BrokerAclOperation.RegisterEndpoint`.
- **`Grpc/BrokerGrpcService.cs`:**
  - Branch `request.IsTemporary` in `RegisterEndpoint` to `ITemporaryEndpointManager.RegisterAsync`.
  - Override `UnregisterEndpoint` delegating to `ITemporaryEndpointManager.UnregisterAsync`.
  - Map `TemporaryEndpointLimitExceededException` -> `StatusCode.ResourceExhausted`, `TopologyValidationException` -> `StatusCode.FailedPrecondition`, `BrokerAuthorizationException` -> `StatusCode.PermissionDenied`.
  - Normalize Send/Request metrics for temporary destinations.
- **`ServiceBrokerServiceExtensions.cs`:** Register `ITemporaryEndpointStore` (`SqlTemporaryEndpointStore`), `ITemporaryEndpointManager` (`TemporaryEndpointManager`), and `TemporaryEndpointReaperWorker` (`IHostedService`) as `Singleton`.

---

## 3. Existing Tests to Update & New Unit Tests

### Existing Tests Updated for Schema v2 -> v3
- `src/ServiceBroker.Net.Tests/Unit/TopologyModelAndScriptGeneratorTests.cs` (lines 47 & 50: `CurrentSchemaVersion == 3`, `model.MetadataTables.Count == 6`).
- `src/ServiceBroker.Net.Tests/Integration/SelectiveDlqAndErrorRoutingSqlIntegrationTests.cs` (line 708: `CurrentSchemaVersion == 3`).

### New Unit Test File
- **`src/ServiceBroker.Net.Tests/Unit/TemporaryEndpointServiceUnitTests.cs`** covering:
  - Schema v3 DDL, `IX_sb_TemporaryEndpoints_State_ExpiresAtUtc`, zero-DDL default least-privilege grants, and `includeTemporaryEndpointDdlGrants = true`.
  - `AllowTemporaryEndpointDdl = false` fails closed under `ValidateOnly`/`None` with `FailedPrecondition`; `true` allows temporary DDL; `AutoCreate` allows automatically.
  - `MaxTemporaryEndpoints` cap enforced (counting `Active` + `Draining` rows) and idempotent same-owner renewal allowed at the cap.
  - Durable/temporary name collision rejected (`InvalidArgument`).
  - Ownership enforcement (`OwnerPrincipalId` / `OwnerInstanceId`) rejects cross-principal/cross-instance `UnregisterEndpoint`, re-register, and `ConsumeStream` (`PermissionDenied`, `EventId 7007`).
  - 6-step teardown ordering, deferred `State = Draining` on lock timeout (`1222`), and `ReapExpiredAndDrainingAsync` retry.
  - `DeadLetterRouter` skips DLQ write when `HasDeadLetterQueue = false` (`EventId 3006`), still routes to `CustomErrorEndpoint` if configured, and preserves `PublishFaults`.
  - `ServiceBrokerMetrics` emits `"tmp:*"` instead of raw `tmp-*` endpoint names.
  - `SqlServerTransportOptionsValidator` rejects invalid bounds.

---

## 4. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (including `ServiceComplexityAndManagementApiUnitTests` `TableExistsSql` assertion!).
