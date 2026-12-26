# Wave 6 — Real SQL Server Integration Tests & `ArchitectureGuardTests`

## Goal

Lock in strict assembly isolation and layered namespace DAG rules for `ServiceBroker.Net.Sagas` in `ArchitectureGuardTests`, and verify Feature #07 end-to-end against real SQL Server (Testcontainers) covering optimistic/pessimistic concurrency, atomic Saga + Outbox + Inbox persistence, retrying execution strategy compatibility, native `BEGIN CONVERSATION TIMER` scheduling, `CorrelateBy` SQL translation, finalization deletion, and `PartitionKey = CorrelationId` FIFO ordering.

---

## 1. Modified File (1)

1. **`src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs`**
   - Add `SagasAssemblyHasZeroEfCoreSqlClientTestingServiceAndTestBenchDependencies()` verifying zero references to `EntityFrameworkCore`, `SqlClient`, `Npgsql`, `Sqlite`, `ServiceBroker.Net.Testing`, `ServiceBroker.Net.Service`, or `TestBench`.
   - Add `SagasInternalNamespacesHaveZeroCyclesAndRespectLayeredDependencies()` enforcing:
     - `ServiceBroker.Net.Sagas.Exceptions` -> `[]`
     - `ServiceBroker.Net.Sagas.Diagnostics` -> `[]`
     - `ServiceBroker.Net.Sagas.Activities` -> `[Exceptions, Diagnostics]`
     - `ServiceBroker.Net.Sagas.Configuration` -> `[Exceptions, Diagnostics, Activities]`
     - `ServiceBroker.Net.Sagas.Persistence` -> `[Exceptions, Diagnostics, Configuration]`
     - `ServiceBroker.Net.Sagas.Runtime` -> `[Exceptions, Diagnostics, Activities, Configuration, Persistence]`
     - `ServiceBroker.Net.Sagas` (root) -> `[Exceptions, Diagnostics, Activities, Configuration, Persistence, Runtime]`
   - Confirm existing `Abstractions`, `Client`, `Outbox.Abstractions`, `EntityFrameworkCore`, `Testing`, and `Service` guards remain green with zero regressions.

---

## 2. New Integration Test File (1)

Create **`src/ServiceBroker.Net.Tests/Integration/SagaSqlIntegrationTests.cs`** (`[TestCategory(TestCategories.Integration)]`, Testcontainers SQL Server):
1. **Concurrent competing events (`Optimistic`):** Multiple concurrent events targeting the same `CorrelationId` resolve via optimistic `Version` retries with **zero** lost updates and **zero** duplicate outgoing messages.
2. **Concurrent competing events (`Pessimistic`):** Same contention scenario using `SqlServerSagaLockStrategy` (`WITH (UPDLOCK, ROWLOCK)`) completes with exact expected final count/state.
3. **Atomic Saga + Outbox + Inbox commit & rollback:** Domain entity, `TState`, `InboxState`, and downstream `OutboxMessage` commit atomically in one transaction and roll back completely when an activity throws (no orphaned rows, no phantom outgoing messages).
4. **Retrying execution strategy (`EnableRetryOnFailure()`):** Full saga execution (including `Optimistic` conflict retry) succeeds under `SqlServerRetryingExecutionStrategy`.
5. **Real SQL Server `BEGIN CONVERSATION TIMER` timeout & stale-token race:** Scheduled timeout fires after delay even across consumer host restart; cancelling via `Unschedule` or rescheduling discards stale/obsolete timeout deliveries cleanly.
6. **`CorrelateBy` parameterized SQL query:** Non-PK correlation locates the exact saga row cleanly and ignores `null` selector values.
7. **`SetCompletedWhenFinalized()` deletion:** Finalized saga rows are deleted from SQL Server (leaving 0 rows behind).
8. **`PartitionKey = CorrelationId` FIFO ordering:** Sequential dependent events published with `PartitionKey = CorrelationId` execute in strict FIFO order on the saga endpoint.

---

## 3. Verification Gate

1. Confirm `dotnet --version` starts with `10.` and Docker is running.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
5. `dotnet test --no-build --blame-hang-timeout 180s --filter FullyQualifiedName~SagaSqlIntegrationTests`.
