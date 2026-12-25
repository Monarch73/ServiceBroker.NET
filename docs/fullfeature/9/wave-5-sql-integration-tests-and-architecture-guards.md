# Wave 5 — Real SQL Server Integration Tests & Architecture Guards

## Goal

Validate atomic DLQ + `Fault<T>` commit/rollback, `IncludeStackTraceInDeadLetters` secret scrubbing, `Fault<Fault<T>>` suppression, gRPC API-key ACL enforcement (`ImplicitFaultPublishForConsumers`), and all 5 lifecycle observers against real SQL Server Testcontainers — and confirm `ArchitectureGuardTests` passes with zero regressions.

---

## File to Create (1)

### `src/ServiceBroker.Net.Tests/Integration/FaultEventsAndObserversSqlIntegrationTests.cs`
Decorated with `[TestCategory(TestCategories.Integration)]`, reusing the repository's shared SQL Server Testcontainers fixture (`SqlServerContainerFixture` / existing integration test helpers), covering all 6 scenarios:

1. **Tier 1 + Tier 2 Exhaustion -> Atomic DLQ + `Fault<SubmitOrder>` + Catch-All `Fault`:**
   - Configure `orders` with `PublishFaults = true`, 1 immediate retry, and 1 short delayed redelivery.
   - Verify terminal failure writes **1** entry to `[sb].[q_orders_dlq]` AND delivers **1** `Fault<SubmitOrder>` to `IConsumer<Fault<SubmitOrder>>` AND **1** `Fault` to catch-all `IConsumer<Fault>`.
   - Assert `FaultId`, `FaultedMessageId`, `Timestamp`, `FaultedMessageTypes`, `FaultHostInfo`, `Message`, `Exceptions` (`StackTrace == null`), `CorrelationId`/`CausationId`/`ConversationId`/`PartitionKey`, `traceparent`, and headers (`sb-original-message-id`, `sb-original-endpoint`, `sb-message-kind = "fault"`).
2. **`IncludeStackTraceInDeadLetters = true` & Secret Scrubbing:**
   - Consumer throws an exception containing a secret token/password pattern with `IncludeStackTraceInDeadLetters = true`.
   - Verify `FaultExceptionInfo.StackTrace` is populated AND both `Message` and `StackTrace` have secrets scrubbed over real gRPC & SQL.
3. **`Fault<Fault<T>>` Suppression Over Real SQL:**
   - Configure fault-alerting endpoint with `PublishFaults = true` and a failing `IConsumer<Fault<SubmitOrder>>`.
   - Verify the failed `Fault<SubmitOrder>` dead-letters directly with **zero** secondary fault events published.
4. **Transactional Rollback Atomicity:**
   - Induce a settlement failure inside the SQL transaction during `ProcessDeadLetterAsync`.
   - Verify **neither** a DLQ entry **nor** a `Fault<SubmitOrder>` event is committed.
5. **Authenticated gRPC (`GrpcAuthMode.ApiKey`) + ACL Integration:**
   - `ImplicitFaultPublishForConsumers = true` with `AllowConsume` only -> terminal dead-letter + `Fault<SubmitOrder>` publish **succeeds**.
   - `ImplicitFaultPublishForConsumers = false` with `AllowConsume` only -> fails with `PermissionDenied`, zero DLQ entry, zero fault event, and zero poison strike (`is_receive_enabled = 1`).
   - Adding `AllowPublish` for `urn:fault:*` + `urn:message:servicebroker.net:fault:v1` -> **succeeds**.
6. **End-to-End Lifecycle Observers Over Real gRPC + SQL:**
   - Attach all 5 observers (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`) including one throwing observer.
   - Drive real send, publish, consume, retry, and faulted delivery.
   - Verify exact `Pre` -> `Post` / `Fault` ordering, `IReceiveObserver` vs `IConsumeObserver` retry counts, throwing observer isolation, and clean `PreStop` / `PostStop` on shutdown.

---

## Architecture Guards Verification

Confirm existing `ArchitectureGuardTests` passes unchanged:
- Zero new namespaces and zero acyclic DAG edge changes in `ServiceBroker.Net.Service`.
- Zero `SqlClient`, `gRPC`, `Protobuf`, or EF Core leaks into `ServiceBroker.Net.Abstractions`.
- Zero `Microsoft.Data.SqlClient` or EF Core leaks into `ServiceBroker.Net.Client`.
- Zero `END CONVERSATION WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`.
- All `RCS1060` / `IDE0130` / `IDE0161` checks green.

---

## Deterministic Gate (Wave 5)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
5. `dotnet test --no-build --blame-hang-timeout 60s --filter FullyQualifiedName~FaultEventsAndObserversSqlIntegrationTests`
