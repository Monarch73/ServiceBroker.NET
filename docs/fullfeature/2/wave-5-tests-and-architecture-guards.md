# Wave 5 — Architecture Guards, Unit/Component Tests & SQL Server Integration Tests

## Goal

Lock down all dependency boundaries and layered namespace DAGs in `ArchitectureGuardTests`, write comprehensive SQLite + `ITestHarness` unit/component test suites covering `AC-1`–`AC-14`, and add real SQL Server `Testcontainers.MsSql` integration tests verifying multi-replica `UPDLOCK, READPAST, ROWLOCK`, crash recovery, concurrent redelivery races, atomic rollback, and `SqlServerRetryingExecutionStrategy`.

---

## Changes

### 1. `src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs` (edit)
Add tests verifying:
- `Abstractions`, `Client`, and `Outbox.Abstractions` have **zero** references to `EntityFrameworkCore` or `SqlClient` (`Outbox.Abstractions` also has zero references to `Grpc`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, or `TestBench`).
- `ServiceBroker.Net.EntityFrameworkCore` has **zero** references to `Microsoft.Data.SqlClient`, `Npgsql`, `Microsoft.Data.Sqlite`, `ServiceBroker.Net.Service`, or `ServiceBroker.Net.TestBench`.
- `ServiceBroker.Net.EntityFrameworkCore` internal namespaces have zero circular dependencies and strictly respect the layered DAG:
  - `Entities` -> `[]`
  - `Configuration` -> `[Entities]`
  - `Locking` -> `[Entities]`
  - `Stores` -> `[Entities, Configuration, Locking]`
  - `Runtime` -> `[Entities, Configuration, Locking, Stores]`
  - Root (`ServiceBroker.Net.EntityFrameworkCore`) -> `[Configuration, Locking, Stores, Runtime]`

### 2. Unit & Component Test Suites (`src/ServiceBroker.Net.Tests/Unit/Outbox/`, `TestCategory=Unit`, SQLite + `ITestHarness`)
Follow `RCS1060` (1 top-level type per file) and `IDE0130` (namespace matching folder `ServiceBroker.Net.Tests.Unit.Outbox`). Use `ManualTimeProvider` or wall-clock-safe waits — zero `Thread.Sleep` or flaky polling.

- **`BusOutboxTests.cs`:**
  - Commit atomicity: saving `TestOrderEntity` + calling scoped `IPublishEndpoint.PublishAsync` / `ISendEndpointProvider.GetSendEndpointAsync(...).SendAsync(...)` delivers via `OutboxDeliveryService<TDbContext>` and appears in `harness.Published` / `harness.Sent`.
  - Uncommitted / failed `SaveChangesAsync`: zero rows in `OutboxMessages`, zero messages delivered.
  - `IBus` bypass: singleton `IBus.PublishAsync` / `GetSendEndpointAsync` delivers directly without creating `OutboxMessage` rows.
  - Pipeline parity: global `ISendFilter`/`IPublishFilter` execute on capture (and short-circuit prevents persistence), custom headers, `PartitionKey`, `CorrelationId`, `CausationId`, `TimeToLive`, polymorphic `MessageTypes`, reserved `sb-*` header rejection, `MaxMessageSizeBytes` check, and W3C `traceparent`/`tracestate` persisted in `EnvelopeJsonUtf8` & columns.
  - Contiguous-run batching: interleaved `Send` + `Publish` rows preserve `SequenceNumber` order and respect `MaxBatchPayloadBytes`.
  - Works in both standalone `AddServiceBrokerTestHarness(cfg => ...)` and override (`AddServiceBrokerClient` + `AddServiceBrokerTestHarness()`) modes.
- **`ConsumerInboxTests.cs`:**
  - Duplicate `(MessageId, EndpointName)` skipped, consumer executes once, delivery ACKed, `servicebroker.inbox.duplicates_skipped` increments.
  - Same `MessageId` delivered to two distinct endpoints sharing the same `DbContext` executes once per endpoint.
  - Zero double-send: consumer invoking `context.PublishAsync`, `context.PublishBatchAsync`, `context.GetSendEndpointAsync`, DI `IPublishEndpoint`, and DI `ISendEndpointProvider` writes all messages to `OutboxMessages` (with `InboxMessageId` / `InboxEndpointName` and ambient `CorrelationId`/`CausationId`), `DeliveryAck` carries 0 piggybacked sends/publishes (`FromConsumerAck == false`), and each message is delivered once.
  - `context.RespondAsync` preserved on `DeliveryAck` for Request/Response (`IRequestClient<TRequest>`).
  - Atomic rollback: consumer mutates domain entity, publishes downstream event, then throws (tested **both** with and without consumer calling `dbContext.SaveChangesAsync()` mid-handler) -> 0 domain rows, 0 `InboxState` rows, 0 `OutboxMessage` rows; subsequent Tier 1 immediate retry or Tier 2 delayed redelivery succeeds cleanly.
- **`OutboxDeliveryAndCleanupTests.cs`:**
  - Transient transport failure: increments `AttemptCount`, persists secret-redacted `LastError`, sets exponential backoff `NextAttemptAtUtc`, releases locks on unattempted rows without incrementing `AttemptCount`, delivers on recovery after virtual `TimeProvider` advance.
  - Crash recovery: rows whose `LockedUntilUtc <= now` are reclaimed and delivered by a second worker.
  - Graceful shutdown: cancelling delivery mid-batch releases undelivered claimed locks promptly.
  - `InboxCleanupService`: purges expired `InboxStates` and delivered `OutboxMessages` in bounded batches (`CleanupBatchSize`), keeps pending rows and rows within retention, respects `OutboxRetentionWindow = null`.
  - OpenTelemetry `ActivityLink` connects delivery span to captured `TraceParent`/`TraceState`.
  - Multi-`DbContext` isolation: two `DbContext`s registered side by side with independent options/lock strategies.
  - Fail-fast configuration checks: duplicate `AddEntityFrameworkOutbox<T>`, dual `UseBusOutbox()`, invalid option bounds, missing `AddServiceBrokerOutboxInboxEntities()` on `StartAsync`, and DI `ValidateScopes = true` / `ValidateOnBuild = true`.

### 3. SQL Server Integration Tests (`src/ServiceBroker.Net.Tests/Integration/SqlServerOutboxInboxIntegrationTests.cs`, `TestCategory=Integration`)
Reuse `SqlServerTestFixture.CreateIsolatedDatabaseAsync()` (ephemeral Service-Broker-enabled database dropped on disposal):
1. **Multi-Replica `UPDLOCK, READPAST, ROWLOCK` Delivery:** Seed 200+ pending `OutboxMessage` rows; run 4 concurrent `OutboxDeliveryService<TDbContext>` instances in parallel; assert every row is delivered **exactly once** with zero deadlocks and zero duplicates.
2. **Crash Recovery:** Claim rows with worker A without marking delivered; advance `TimeProvider` past `LockDuration`; assert worker B reclaims and delivers every row once.
3. **Concurrent Redelivery Race on `InboxStates`:** Dispatch the same `(MessageId, EndpointName)` concurrently across 2 parallel scopes against SQL Server; assert consumer side effect executes **exactly once** and both scopes succeed without faulting.
4. **Atomic Consumer Crash Rollback:** Consumer inserts domain entity, calls `SaveChangesAsync()`, emits downstream outbox message, then throws; verify 0 domain rows, 0 `InboxState` rows, and 0 `OutboxMessage` rows committed; verify retry commits all three atomically.
5. **`SqlServerRetryingExecutionStrategy` (`EnableRetryOnFailure()`):** Run `InboxConsumeFilter`, `OutboxDeliveryService`, and `InboxCleanupService` end-to-end against SQL Server with `EnableRetryOnFailure()` enabled.

---

## Wave 5 Gate

Run sequentially:
1. `dotnet --version` (confirm `10.x`)
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --filter TestCategory=Unit`
5. `dotnet test --no-build --filter TestCategory=Integration` (if Docker is available; otherwise note explicitly for Wave 6 / CI).
