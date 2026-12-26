# Wave 5 — SQL Server Integration Tests & Architecture Guards

## Goal

Validate Feature #10 end-to-end against a real SQL Server Testcontainers instance across all 8 critical scenarios (multi-replica fan-out, graceful teardown, crash-orphan reaping, `ValidateOnly` guardrail, `MaxTemporaryEndpoints` cap, Feature #04 ACL + ownership denial, lease renewal & reconnect, and `EnableDeadLetterQueue` semantics + Feature #09 `Fault<T>`), and confirm `ArchitectureGuardTests` stays 100% green with zero DAG or `WITH CLEANUP` violations.

---

## 1. New Integration Test File (1)

Create **`src/ServiceBroker.Net.Tests/Integration/TemporaryEndpointsSqlIntegrationTests.cs`** covering all 8 real SQL Server scenarios:

1. **3-Replica Fan-Out Delivery:** Start 3 concurrent client replicas declaring `TemporaryEndpoint("cache-sync", ...)`. Verify each gets a distinct `tmp-cache-sync-*` SQL queue and row in `[sb].[TemporaryEndpoints]`, and all 3 receive 100% of published `CacheInvalidated` events.
2. **Graceful Teardown (Zero `WITH CLEANUP`):** Call `StopAsync()` on a connected temporary client. Assert subscriptions in `[sb].[Subscriptions]` are deleted immediately, SQL service/queue no longer exist in `sys.services`/`sys.service_queues`, the `[sb].[TemporaryEndpoints]` row is gone, and `sys.transmission_queue` has zero error rows.
3. **Crash-Orphan Reaping:** Simulate an abrupt disconnect (close stream without calling `UnregisterEndpoint`) with a short TTL and fast reaper interval. Wait for `TemporaryEndpointReaperWorker` to tick and assert zero leaked subscriptions, zero leaked SQL services/queues, and zero `[sb].[TemporaryEndpoints]` rows remain.
4. **`ValidateOnly` Guardrail & Opt-In:**
   - With `ProvisioningMode = ValidateOnly` and `AllowTemporaryEndpointDdl = false`, assert temporary `StartAsync()` fails fast with `ServiceBrokerConfigurationException` and zero temporary SQL objects are created.
   - With `ProvisioningMode = ValidateOnly` and `AllowTemporaryEndpointDdl = true`, assert temporary registration succeeds while durable schema validation remains enforced.
5. **`MaxTemporaryEndpoints` Cap & Same-Owner Idempotency:** Configure `MaxTemporaryEndpoints = 2`. Connect 2 distinct replicas (succeeds). Assert a 3rd distinct replica fails with `TemporaryEndpointLimitExceededException` (`StatusCode.ResourceExhausted`). Assert re-registering replica #1 by the same owner succeeds idempotently even while at the cap.
6. **Feature #04 gRPC Auth + Ownership Enforcement:** Configure gRPC auth with `AllowConsume: ["tmp-cache-sync-*"]`. Verify owning principal registers/consumes/unregisters successfully, and verify a second principal (or different `OwnerInstanceId`) is denied (`PermissionDenied`) on `UnregisterEndpoint`, re-register, and `ConsumeStream`.
7. **Server-Driven Lease Renewal & Reconnect Recovery:** Configure a short TTL (`~3s`) and leave a temporary consumer idle for `> 2x TTL` while connected. Assert `[sb].[TemporaryEndpoints].[ExpiresAtUtc]` advances continuously and the endpoint stays alive and receives a late published event. After reaping, reconnect cleanly and assert the endpoint is re-provisioned.
8. **`EnableDeadLetterQueue = false` vs `true` + Feature #09 `PublishFaults`:**
   - With `EnableDeadLetterQueue = false` and `PublishFaults = true`: assert no `_dlq` SQL queue/service is created; force terminal failure and verify DLQ write is skipped cleanly while `Fault<T>` is still published and consumed.
   - With `EnableDeadLetterQueue = true`: assert paired `_dlq` SQL queue/service is created, populated on terminal failure, and dropped cleanly on graceful teardown.

---

## 2. Architecture Guard & Regression Verification

- Confirm **`ArchitectureGuardTests`** passes unchanged:
  - Zero new namespaces and zero DAG edge changes.
  - Zero `END CONVERSATION ... WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`.
  - Zero `SqlClient`/`Grpc`/ASP.NET Core leaks into `Abstractions`, `Client`, or `Testing`.
- Run regression pass against:
  - `TopologyProvisioningIntegrationTests` (verifies Schema v3 `AutoCreate`, upgrade, `ValidateOnly`, and `NEW_BROKER` purge).
  - `SelectiveDlqAndErrorRoutingSqlIntegrationTests` (verifies Feature #08 compatibility with Schema v3).

---

## 3. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
5. `dotnet test --no-build --blame-hang-timeout 60s --filter "FullyQualifiedName~TemporaryEndpointsSqlIntegrationTests|FullyQualifiedName~TopologyProvisioningIntegrationTests|FullyQualifiedName~SelectiveDlqAndErrorRoutingSqlIntegrationTests"` (all green).
