# Wave 5 — SQL Server Integration Tests & Architecture Guards

## Goal

Validate Feature #12 end-to-end against a real SQL Server Testcontainers instance across 7 critical scenarios (unordered & partitioned batches, partial tail `TimeLimit` flush, graceful shutdown flush, abrupt consumer kill mid-batch with zero committed message loss, terminal batch failure DLQ + atomic `Fault<T>`, and credit limit rejection), and confirm `ArchitectureGuardTests` remains 100% green.

---

## 1. New Integration Test File (1)

Create **`src/ServiceBroker.Net.Tests/Integration/BatchConsumerSqlIntegrationTests.cs`** covering all 7 real SQL Server scenarios:

1. **200 Unordered Messages in Batches of 25:** Configure `MessageLimit = 25`, `TimeLimit = 5s`. Publish/send 200 messages across pooled dialogs and assert exactly `8` invocations of `25` messages each (`BatchCompletionMode.MessageLimit`) with zero duplicates or losses.
2. **200 Partitioned Messages (Single `PartitionKey`) in Batches of 25:** Publish/send 200 messages sharing one `PartitionKey`. Assert opt-in pipelined `RECEIVE` delivers strict FIFO sequence order in exact batches of `25` (`8` invocations).
3. **Partial Tail `TimeLimit` Flush:** Send `37` messages with `MessageLimit = 25`, `TimeLimit = 500ms`. Assert batch #1 has `25` items (`BatchCompletionMode.MessageLimit`) and batch #2 has `12` items (`BatchCompletionMode.TimeLimit`).
4. **Graceful Shutdown Flush:** Send `10` messages with `MessageLimit = 25`, `TimeLimit = 10s`. Once buffered, call `StopAsync()` and assert the partial batch flushes cleanly with `BatchCompletionMode.Shutdown` and settles before exit (zero remaining queue depth).
5. **Abrupt Consumer Kill Mid-Batch (Zero Message Loss):** Send `25` messages, hold the consumer mid-execution before returning, abruptly terminate/cancel the consumer stream/client without sending ACK, verify the outer SQL `RECEIVE` transaction rolls back cleanly, start a replacement client replica, and assert all `25` messages are delivered and committed with zero loss.
6. **Terminal Batch Failure -> DLQ + Atomic `Fault<T>`:** Configure `PublishFaults = true` with retries disabled (`UseImmediateRetry(r => r.None())`, `UseDelayedRedelivery(d => d.None())`). Throw inside the batch consumer on a batch of `5` messages and assert all `5` messages arrive in the endpoint's DLQ and all `5` `Fault<T>` events are published and consumed atomically.
7. **Credit Limit Rejection:** Configure server `MaxClientCreditsPerStream = 16` and client batch `MessageLimit = 32`. Assert client `StartAsync()` fails fast with `ServiceBrokerConfigurationException` (`StatusCode.InvalidArgument`).

---

## 2. Architecture Guard & Regression Verification

- Confirm **`ArchitectureGuardTests`** passes unchanged:
  - Zero new namespaces and zero DAG edge changes (including acyclic `ServiceBroker.Net.Client` DAG).
  - Zero `END CONVERSATION ... WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`.
  - Zero `SqlClient`/`Grpc`/ASP.NET Core leaks into `Abstractions`, `Client`, or `Testing`.
- Run regression pass against:
  - `TemporaryEndpointsSqlIntegrationTests` (verifies Feature #10 compatibility and Schema v3).
  - `FaultEventsAndObserversSqlIntegrationTests` (verifies Feature #09 compatibility).

---

## 3. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
5. `dotnet test --no-build --blame-hang-timeout 60s --filter "FullyQualifiedName~BatchConsumerSqlIntegrationTests|FullyQualifiedName~TemporaryEndpointsSqlIntegrationTests|FullyQualifiedName~FaultEventsAndObserversSqlIntegrationTests"` (all green).
