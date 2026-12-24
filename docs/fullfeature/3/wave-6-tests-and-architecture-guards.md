# Wave 6 — Comprehensive Tests & Architecture Guards

## Goal

Achieve thorough unit, real SQL Server integration (including end-to-end transactional EF Core Outbox/Inbox scheduling), concurrency/race, scale/dialog-leak, and architectural guardrail coverage for Feature #03 across every acceptance criterion (`AC-1` – `AC-15`).

---

## Part A — Architecture Guard Verification (`src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs`)

Verify (and extend if any new invariant needs explicit assertion):
- Zero `WITH CLEANUP` anywhere in `Client` or `Service` runtime paths outside `SqlDialogMaintenanceStore.cs` (including `SqlScheduledMessageStore.cs` and `ScheduledMessageService.cs`).
- Zero cycles and 100% layered DAG compliance in `ServiceBroker.Net.Service`, `ServiceBroker.Net.Testing`, and `ServiceBroker.Net.EntityFrameworkCore` (explicitly covering `OutboxMessageScheduler<TDbContext>` in `Runtime`).
- Zero `SqlClient` / `EntityFrameworkCore` / `Service` dependencies in `Abstractions`, `Client`, and `Testing`.
- Zero block-scoped namespaces and zero duplicate top-level types per file (`RCS1060`).

---

## Part B — Additional Unit Tests (`[TestCategory(TestCategories.Unit)]`)

Ensure full branch coverage across:
1. `TopologyModelAndScriptGeneratorTests.cs`:
   - Schema v2 objects, deterministic script, least-privilege grants for `[sb].[ScheduledMessages]` & `[sb].[q_scheduler]` & scheduler contract/service, zero `ACTIVATION`, zero `WITH CLEANUP`.
2. `ScheduledMessageServiceTests.cs`:
   - Past/zero immediate dispatch, `Math.Ceiling` sub-second rounding to `1s`, `> int.MaxValue` seconds rejection, empty/invalid endpoint rejection, `MessageTooLargeException`, `CancelAsync` (`true` vs `false` vs `Guid.Empty`), `DeleteCompletedScheduledMessages = true` vs `false`, `ScheduledMessageWorker` `DialogTimer` claim+dispatch vs already-cancelled no-op vs `EndDialog`/`Error` system message handling.
3. `ClientMessageSchedulerTests.cs`:
   - All `IMessageScheduler`, `IBus`, and `ConsumeContext` overloads, filter execution & short-circuit throwing `InvalidOperationException`, `SendContext.ScheduledEnqueueTime` single & batch (mixed immediate + scheduled items), `TimeToLive` relative to `ScheduledEnqueueTime`, `sb-scheduled-enqueue-time` header, atomic consume-and-schedule commit/rollback/same-attempt & cross-transaction cancel, and `ITestHarness.Scheduled` + `GetPendingScheduledMessageCount()` virtual-time determinism.
4. `OutboxMessageSchedulerTests.cs`:
   - `UseBusOutbox()` scheduling, 3-stage `CancelScheduledAsync`, `OutboxDeliveryBatcher` chunk isolation, `OutboxDeliveryService` `ScheduleRawAsync`, and `UseEntityFrameworkInbox<TDbContext>()` atomic capture + same-attempt cancel.
5. `ScheduledMessageManagementTests.cs`:
   - `GET /api/v1/scheduled` default/clamped `maxCount`, payload & sensitive header redaction when `EnablePayloadInspection == false` vs exposed when `true`.
   - `DELETE /api/v1/scheduled/{tokenId}` returns `403` in `ReadOnlyMode`, `400` on malformed GUID, `200` on cancel, `404` when already dispatched/unknown.
   - `PipelineDiagnosticsService` excludes `q_scheduler` from `Endpoints` and populates positional `SchedulerQueueDepth` & `PendingScheduledMessageCount`.

---

## Part C — Real SQL Server Integration Tests (`src/ServiceBroker.Net.Tests/Integration/MessageSchedulingIntegrationTests.cs`)

Tagged `[TestClass]`, `[TestCategory(TestCategories.Integration)]`, using `SqlServerTestFixture.CreateIsolatedDatabaseAsync(...)` (Testcontainers SQL Server):

1. **`ScheduledSendAndPublishFireAccuratelyAfterDelay`**:
   - Schedule a command (`ScheduleSendAsync`, 2s delay) and an event (`SchedulePublishAsync`, 2s delay, 2 subscribed endpoints) + a message via `SendContext.ScheduledEnqueueTime` with `TimeToLive = TimeSpan.FromSeconds(10)`.
   - Assert none arrive before ~1.5s, all arrive after ~2s with `sb-scheduled-enqueue-time` header and valid `ExpiresAt`.
   - Assert `GET /api/v1/diagnostics/overview` excludes `q_scheduler` from `Endpoints` and returns `PendingScheduledMessageCount == 0` after dispatch.
2. **`ScheduledMessagesSurviveServiceHostRestart`**:
   - Schedule a message 4s in the future -> verify `Pending` row exists in `[sb].[ScheduledMessages]` and `GET /api/v1/scheduled` returns metadata with `PayloadRedacted == true` -> stop `ServiceBroker.Net.Service` completely -> start a fresh `ServiceBroker.Net.Service` instance against the same DB -> assert the message fires and is consumed once.
3. **`CancelScheduledMessagePreventsDeliveryAndHandlesIdempotentAndPostFireCancel`**:
   - Schedule message 10s out -> verify `GET /api/v1/scheduled` lists it -> call `CancelScheduledAsync(handle.TokenId)` -> returns `true` -> second cancel returns `false` -> verify zero messages delivered and zero open scheduler dialogs in `sys.conversation_endpoints`.
   - Also verify `DELETE /api/v1/scheduled/{tokenId}` returns `403` under `ReadOnlyMode = true`, `200` when `ReadOnlyMode = false`, and `404` after already cancelled/dispatched.
4. **`ConcurrentCancelVsFireRaceExecutesExactlyOneOutcomeWithoutDeadlocks`**:
   - Schedule 40 messages at `1s` delay; launch concurrent `CancelScheduledAsync` tasks right around the 1s mark.
   - Assert for every single `TokenId`: `(deliveredCount == 1 && !cancelled) || (deliveredCount == 0 && cancelled)` — strictly XOR, zero exceptions/deadlocks, zero leaked dialogs in `sys.conversation_endpoints`.
5. **`AtomicConsumeAndScheduleCommitsOnSuccessAndRollsBackOnThrow`**:
   - Consumer receives trigger message, calls `context.ScheduleSendAsync` (2s delay):
     - Attempt 1 throws -> verify 0 rows in `[sb].[ScheduledMessages]` and 0 follow-up messages delivered.
     - Attempt 2 succeeds -> verify follow-up message fires after 2s with matching `CorrelationId` and `CausationId == trigger.MessageId`.
6. **`SchemaV1ToV2UpgradeAndNewBrokerPurgeScheduledMessages`**:
   - Seed a v1 `SchemaVersions` row (and v1 tables) -> run `TopologyProvisioner` `AutoCreate` -> verifies upgrade to `Version = 2`, `[sb].[ScheduledMessages]` and `[sb].[q_scheduler]` created.
   - Seed a `[sb].[ScheduledMessages]` row -> execute `ALTER DATABASE ... SET NEW_BROKER` -> re-run `AutoCreate` -> verifies `BrokerGuidChanged == true` and `[sb].[ScheduledMessages]` purged cleanly.
7. **`LeastPrivilegeZeroDdlRoleExecutesSchedulingAndManagementInspection`**:
   - Provision offline via `TopologyScriptGenerator.GenerateProvisioningScript(model, grantRoleName: "sb_service_runtime")` -> start `Service` in `ValidateOnly` mode under restricted zero-DDL SQL login -> schedule, cancel, fire, and query `GET /api/v1/scheduled` cleanly.
8. **`FiveHundredConcurrentTimersFireWithoutLeakedDialogsAndRespectAuditRetentionOption`**:
   - Run 500 concurrent 1–2s scheduled messages under default `DeleteCompletedScheduledMessages = true` -> all 500 delivered, `COUNT(*) FROM [sb].[ScheduledMessages] == 0`, `COUNT(*) FROM sys.conversation_endpoints WHERE far_service = '//servicebroker.net/services/system/scheduler' AND state NOT IN ('CD') == 0`.
   - Verify a separate run with `DeleteCompletedScheduledMessages = false` retains rows with `Status = 1` (`DispatchedAtUtc IS NOT NULL`) and `Status = 2` (`Cancelled`).
9. **`TransactionalOutboxAndInboxScheduledMessagesCommitWithDbContextAndFireViaNativeTimer`**:
   - Against real SQL Server with `UseBusOutbox()` and `UseEntityFrameworkInbox<TDbContext>()`:
     - Stage a domain write + `IMessageScheduler.ScheduleSendAsync` (2s delay) -> before `SaveChangesAsync()`, cancel a second unsaved scheduled message (returns `true`, never persisted).
     - Commit `SaveChangesAsync()` -> verify `OutboxDeliveryService` dispatches the surviving row via `ScheduleRawAsync` -> native `BEGIN CONVERSATION TIMER` fires after ~2s and delivers once.
     - Cancel a committed pending outbox row before delivery -> returns `true` and never reaches SQL Server `[sb].[ScheduledMessages]`.
     - Inside a consumer using `UseEntityFrameworkInbox<TDbContext>()`, call `context.ScheduleSendAsync` (2s delay) -> verify scheduled message commits atomically with `InboxState` and domain state and delivers after ~2s.

---

## Wave 6 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --filter TestCategory=Unit`.
5. If Docker is running, run `dotnet test --no-build --filter "FullyQualifiedName~MessageSchedulingIntegrationTests|FullyQualifiedName~TopologyProvisioningIntegrationTests|FullyQualifiedName~SqlServerOutboxInboxIntegrationTests"`.
