# Feature 03 Specification & Execution Plan: Public Message Scheduling & Cancellation (`IMessageScheduler`)

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/03-message-scheduling.md`](../03-message-scheduling.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage; always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` remains enabled across packable packages to validate package structure, metadata, and TFM integrity.
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #03 relies solely on universal native SQL Server Service Broker primitives (`BEGIN DIALOG CONVERSATION`, `BEGIN CONVERSATION TIMER`, `WAITFOR (RECEIVE ...)`, PK-first `DELETE/UPDATE ... OUTPUT`, `DATETIME2(3)`), so it runs cleanly on SQL Server 2022 and SQL Server 2025 with zero legacy workarounds.
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `<EnablePackageValidation>true</EnablePackageValidation>`).

---

## 1. Goal & Scope

Expose native SQL Server Service Broker `BEGIN CONVERSATION TIMER` durability as a first-class public message scheduling and cancellation API across `IMessageScheduler`, `IBus`, `ConsumeContext`, `SendContext.ScheduledEnqueueTime`, EF Core Transactional Outbox & Consumer Inbox, zero-Docker `ITestHarness` virtual-time testing, and the Management API / WebUI — with zero table polling and atomic consume-and-schedule semantics.

### In Scope
- **Public Contracts (`ServiceBroker.Net.Abstractions`):**
  - `ServiceBroker.Net.Messaging.IMessageScheduler` and `ScheduledMessageHandle`.
  - Clean interface evolution:
    - `IBus : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler`
    - `ConsumeContext : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler`
  - `DateTimeOffset? ScheduledEnqueueTime { get; set; }` on `SendContext` (inherited by `SendContext<TMessage>` and `PublishContext<TMessage>`).
  - `ServiceBrokerHeaders.ScheduledEnqueueTime` (`"sb-scheduled-enqueue-time"`).
  - Management DTOs (`ScheduledMessageOperationKind`, `ScheduledMessageStatus`, `ScheduledMessageDto`, `ScheduledMessagesResponse`, `CancelScheduledMessageResponse`).
  - `PipelineOverviewDto` gains `long SchedulerQueueDepth` and `long PendingScheduledMessageCount` directly as positional primary constructor parameters right after `BusQueueDepth`.
  - OpenTelemetry diagnostics constants (`Operations.Schedule`, `Operations.CancelSchedule`, `Tags.ServiceBrokerScheduleTokenId`) and `ServiceBrokerMetrics` counters (`servicebroker.messages.scheduled`, `servicebroker.messages.schedule_dispatched`, `servicebroker.messages.schedule_cancelled`).
- **Additive gRPC Wire Contract (`protos/servicebroker/v1/broker.proto`):**
  - `ScheduleMessage` and `CancelScheduledMessage` unary RPCs on `BrokerService`.
  - `ScheduledOperationKind`, `ScheduledOutgoingMessage`, `ScheduleMessageRequest`/`Response`, `CancelScheduledMessageRequest`/`Response`.
  - `repeated ScheduledOutgoingMessage downstream_schedules = 5;` on `DeliveryAck`.
- **SQL Server Broker Engine (`ServiceBroker.Net.Service`):**
  - Schema v2 topology additions (`[sb].[ScheduledMessages]`, `[sb].[q_scheduler]`, `//servicebroker.net/v1/contracts/scheduler`, `//servicebroker.net/services/system/scheduler`) across `TopologyModel`, `TopologyProvisioner` (idempotent v1->v2 upgrade, `ValidateOnly`, `NEW_BROKER` purge), and `TopologyScriptGenerator` (idempotent DDL + least-privilege runtime grants, zero DDL).
  - `IScheduledMessageStore` / `SqlScheduledMessageStore` (`Persistence/`), `IScheduledMessageService` / `ScheduledMessageService` / `ScheduledMessageWorker` (`Broker/`), `MessageSettlementProcessor` atomic `downstream_schedules` handling, and `BrokerGrpcService` / `GrpcConsumeStreamSession` (`Grpc/`).
  - Management REST API (`GET /api/v1/scheduled`, `DELETE /api/v1/scheduled/{tokenId}`), `PipelineDiagnosticsService` overview counts (excluding `q_scheduler` from discovered user endpoints), and Monitoring WebUI (`monitoring.html`) KPI + Scheduled Messages tab.
- **Client Runtime & Extensibility (`ServiceBroker.Net.Client`):**
  - `ClientBus` and `ClientConsumeContext<TMessage>` implement `IMessageScheduler` directly; `ScopedMessageScheduler` is a thin delegator matching `ScopedPublishEndpoint` and `ScopedSendEndpointProvider` (no `ConsumeContextAccessor.CurrentOutgoingBuffer`).
  - Transparent `SendContext.ScheduledEnqueueTime` routing across `SendAsync`/`PublishAsync`/`SendBatchAsync`/`PublishBatchAsync`.
  - Clean `ServiceBroker.Net.Client.Extensibility` evolution (`PreparedOutgoingEnvelope.ScheduleTokenId` & `ScheduledEnqueueTimeUtc`, `IBrokerOutgoingSink.TryRemoveScheduled`, `IBrokerEnvelopePreparer.PrepareScheduleSendAsync`/`PrepareSchedulePublishAsync`, `IRawBrokerTransportDispatcher.ScheduleRawAsync`).
- **First-Class Transactional Outbox & Inbox Scheduling (`ServiceBroker.Net.Outbox.Abstractions` & `ServiceBroker.Net.EntityFrameworkCore`):**
  - `OutboxMessage.ScheduleTokenId` + `OutboxMessage.ScheduledEnqueueTimeUtc` (and matching `OutboxMessageRecord` properties, EF Core configuration index `IX_OutboxMessages_ScheduleTokenId`, lock strategy columns, and entity mapping).
  - `IOutboxMessageBuffer.TryRemoveScheduled(Guid tokenId)` and `IOutboxStore.TryCancelScheduledAsync(Guid tokenId, DateTimeOffset cancelledAtUtc, CancellationToken cancellationToken = default)`.
  - `OutboxMessageScheduler<TDbContext>` registered as `IMessageScheduler` under `UseBusOutbox()`, handling 3-stage cancellation cleanly (unsaved change tracker, committed pending outbox row, and broker timer).
  - `OutboxDeliveryBatcher` isolates scheduled rows into single-item chunks; `OutboxDeliveryService` dispatches them via `IRawBrokerTransportDispatcher.ScheduleRawAsync`.
  - `UseEntityFrameworkInbox<TDbContext>()` captures scheduled sends/publishes directly into `EfCoreBrokerOutgoingSink` in the same EF Core transaction as `InboxState` and domain state, supporting same-attempt `CancelScheduledAsync`.
- **Zero-Docker Virtual-Time Testing (`ServiceBroker.Net.Testing`):**
  - `TimeProvider.CreateTimer`-backed `InMemoryMessageScheduler` in `InMemoryBrokerState` / `InMemoryBrokerGrpcTransport`.
  - First-class `ITestHarness.Scheduled` (`IScheduledMessageList` / `ScheduledMessageRecord`) and `ITestHarness.GetPendingScheduledMessageCount()`.
  - `IInMemoryBrokerObserver.OnScheduled(...)` and `InMemoryBrokerObserver` integration.
- **Documentation, Tests & Architecture Guards:**
  - Updated `README.md` files across root and all 5 packable packages, comprehensive unit + real SQL Server integration tests (including host restart survival, concurrent cancel-vs-fire race, transactional Outbox/Inbox scheduling, 500-timer scale/leak verification, and least-privilege `ValidateOnly`), and strict `ArchitectureGuardTests` enforcement.

### Out of Scope
- Cron / recurring schedules (one-shot delayed delivery only; recurring jobs belong to `Feature #13` / external cron orchestrators).
- Rescheduling in-place (callers cancel `tokenId` and schedule a new message).
- Modifying `ServiceBroker.Net.TestBench` (no TestBench changes are required for Feature #03).

---

## 2. Acceptance Criteria (`AC-1` – `AC-15`)

1. **AC-1 (Scheduled Send & Publish Delivery):** Calling `IMessageScheduler.ScheduleSendAsync` (by `DateTimeOffset` or `TimeSpan`) or `IMessageScheduler.SchedulePublishAsync` (by `DateTimeOffset` or `TimeSpan`) — via `IMessageScheduler`, `IBus`, or `ConsumeContext` — persists a `Pending` row in `[sb].[ScheduledMessages]` and arms a native `BEGIN CONVERSATION TIMER` on `[sb].[q_scheduler]` in one SQL transaction, returning `ScheduledMessageHandle(TokenId, MessageId, ScheduledEnqueueTimeUtc)`. When the timer expires, `ScheduledMessageWorker` (woken exclusively by `DialogTimer`, zero table polling) dispatches the message via `IBrokerMessageDispatcher` (`Send` or multicast `Publish`) in the same SQL transaction and ends the timer dialog cleanly without `WITH CLEANUP`.
2. **AC-2 (Service Host Restart Survival):** Given a message scheduled 5 seconds in the future, when `ServiceBroker.Net.Service` stops completely and restarts before or after the due time, the persisted SQL Server `DialogTimer` fires upon worker reconnect and delivers the message once to the target endpoint(s).
3. **AC-3 (Cancellation Before & After Dispatch):** Calling `CancelScheduledAsync(handle.TokenId)` before timer expiration atomically transitions/deletes the row (`Status = 0`), ends the conversation handle cleanly (no `WITH CLEANUP`), prevents delivery, and returns `true`. Calling `CancelScheduledAsync` a second time, with an unknown `TokenId`, or after the message has already been dispatched returns `false`.
4. **AC-4 (Concurrent Cancel-vs-Fire Race Safety):** Under concurrent `CancelScheduledAsync(tokenId)` and `ScheduledMessageWorker` `DialogTimer` wakeup for the same scheduled message, PK-first atomic DML (`WHERE [TokenId] = @tokenId AND [Status] = 0`) guarantees **exactly one** outcome: either the message is delivered once and cancel returns `false`, OR cancel returns `true` and zero messages are delivered — with zero SQL 1205 lock-order inversion deadlocks and zero leaked dialogs in `sys.conversation_endpoints`.
5. **AC-5 (Past/Zero Delay, Clock Skew, Upper Bound & TTL Semantics):**
   - `scheduledEnqueueTime` is always normalized to UTC.
   - Delays `> TimeSpan.FromSeconds(int.MaxValue)` (~68 years) are rejected immediately with `ArgumentOutOfRangeException` on the client (and `ServiceBrokerConfigurationException` -> gRPC `InvalidArgument` on the server).
   - Past or zero delays (`scheduledUtc <= nowUtc` / `delay <= TimeSpan.Zero`) dispatch immediately via the normal `Send`/`Publish` path without creating a timer row, returning a `ScheduledMessageHandle` whose `CancelScheduledAsync(handle.TokenId)` returns `false`.
   - Sub-second positive future delays on SQL Server round up via `Math.Ceiling` to minimum `TIMEOUT = 1` second (never firing prematurely at `0s`). Server-side clock skew yielding `<= 0s` dispatches immediately inside the transaction.
   - When `SendContext.TimeToLive` is set alongside a future `ScheduledEnqueueTime`, `MessageEnvelope.ExpiresAt` is computed as `scheduledUtc + TimeToLive` (not `nowUtc + TimeToLive`), and `ServiceBrokerHeaders.ScheduledEnqueueTime` (`sb-scheduled-enqueue-time`) records the ISO-8601 UTC scheduled timestamp.
6. **AC-6 (First-Class `IBus`/`ConsumeContext` Scheduling & Transparent `SendContext.ScheduledEnqueueTime` Routing):** Callers can schedule directly via `IBus.Schedule*`, `ConsumeContext.Schedule*`, or scoped `IMessageScheduler`. In addition, setting `ctx.ScheduledEnqueueTime` in the future on `ISendEndpoint.SendAsync`, `IPublishEndpoint.PublishAsync`, `IBus.PublishAsync`, `ConsumeContext.PublishAsync`, `SendBatchAsync`, or `PublishBatchAsync` transparently routes those messages through scheduling; setting it to `null` or `<= nowUtc` preserves immediate delivery. Global `ISendFilter`/`IPublishFilter` execute in FIFO order and short-circuiting prevents scheduling (`IMessageScheduler` throws `InvalidOperationException` if a filter suppresses terminal execution).
7. **AC-7 (Atomic Consume-and-Schedule & Rollback):** Inside `IConsumer<T>`, calling `context.ScheduleSendAsync` / `context.SchedulePublishAsync` / `context.CancelScheduledAsync` (or via scoped `IMessageScheduler`) or setting future `SendContext.ScheduledEnqueueTime` propagates ambient `CorrelationId`/`CausationId`/`ConversationId`, returns `ScheduledMessageHandle` immediately using a client-generated UUIDv7 `TokenId`, and buffers the schedule in `AtomicOutgoingBuffer` -> `DeliveryAck.downstream_schedules` (or captures into `CurrentSink` when `UseEntityFrameworkInbox<TDbContext>()` is active). `MessageSettlementProcessor.ProcessAckAsync` commits the incoming `RECEIVE` and all `downstream_schedules` in **one ACID SQL transaction**. If the consumer throws, `AtomicOutgoingBuffer.Clear()` discards buffered schedules (0 timers created). If the consumer calls `CancelScheduledAsync(handle.TokenId)` within the same attempt before returning, the buffered entry is removed locally and returns `true` without an RPC (falling through to broker cancellation for cross-transaction tokens).
8. **AC-8 (First-Class Feature #2 EF Core Outbox & Inbox Scheduling):**
   - Under `UseBusOutbox()`, `IMessageScheduler` (`OutboxMessageScheduler<TDbContext>`) and future `SendContext.ScheduledEnqueueTime` on `OutboxPublishEndpoint`/`OutboxSendEndpoint` stage `OutboxMessage` rows with `ScheduleTokenId` and `ScheduledEnqueueTimeUtc`, committing atomically with domain writes in `SaveChangesAsync()`. `OutboxDeliveryService` isolates scheduled rows into single-item chunks and dispatches them via `IRawBrokerTransportDispatcher.ScheduleRawAsync` -> native SQL Server `BEGIN CONVERSATION TIMER`.
   - `OutboxMessageScheduler<TDbContext>.CancelScheduledAsync(tokenId)` handles all 3 lifecycle stages cleanly: (1) unsaved in `DbContext.ChangeTracker` (detaches entity -> `true`), (2) committed & pending/unlocked in `OutboxMessages` (`IOutboxStore.TryCancelScheduledAsync` -> `true`), (3) already delivered to broker (delegates to `IBus.CancelScheduledAsync` -> broker timer cancel).
   - Under `UseEntityFrameworkInbox<TDbContext>()`, `ConsumeContext.ScheduleSendAsync`/`SchedulePublishAsync` (and future `SendContext.ScheduledEnqueueTime`) capture into `EfCoreBrokerOutgoingSink` in the same EF Core transaction as `InboxState` and domain state, and same-attempt `CancelScheduledAsync(tokenId)` detaches the staged `OutboxMessage` via `IBrokerOutgoingSink.TryRemoveScheduled(tokenId)`.
9. **AC-9 (Bounded Table Growth & Opt-In Audit Retention):** By default (`SqlServerTransportOptions.DeleteCompletedScheduledMessages = true`), dispatched and cancelled rows are atomically deleted via `DELETE ... OUTPUT DELETED.*` (zero unbounded growth, zero cleanup polling). When set to `false`, rows transition to `Status = 1 (Dispatched)` (setting `DispatchedAtUtc`) or `Status = 2 (Cancelled)` for audit inspection.
10. **AC-10 (Schema v2 Provisioning, Upgrade, `ValidateOnly` & `NEW_BROKER`):**
    - `TopologyModel.CurrentSchemaVersion` bumps to `2`.
    - `TopologyProvisioner` (`AutoCreate`) idempotently upgrades existing v1 databases to v2, detects `NEW_BROKER` across both v1->v2 and v2->v2 restarts, and purges stale handles from `[sb].[ScheduledMessages]` alongside `[sb].[DialogPool]` and `[sb].[DelayedRetryState]`.
    - `ValidateOnly` fails with `TopologyValidationException` when `[sb].[ScheduledMessages]`, `[sb].[q_scheduler]`, scheduler contract/service, or `SCHEMA VERSION:2` is missing, and succeeds under a zero-DDL SQL principal granted only `TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(...)`.
    - A newer database schema version (`> 2`) throws `IncompatibleSchemaVersionException`.
11. **AC-11 (Management API, Diagnostics & Monitoring WebUI):**
    - `GET /api/v1/scheduled?maxCount=50` returns pending scheduled messages ordered by `ScheduledEnqueueTimeUtc ASC`, clamping `maxCount` to `[1, MaxScheduledPeekCount]` (default `50`, max `500`), redacting payloads and sensitive headers unless `ManagementOptions.EnablePayloadInspection == true`.
    - `DELETE /api/v1/scheduled/{tokenId}` respects `ManagementOptions.ReadOnlyMode` (`403 Forbidden`), rejects invalid GUIDs (`400 Bad Request`), returns `200 OK` (`CancelScheduledMessageResponse(tokenId, true)`) when cancelled, and `404 Not Found` (`ProblemDetails` with `cancelled = false`) when already dispatched/cancelled/unknown.
    - `GET /api/v1/diagnostics/overview` returns `PipelineOverviewDto` with first-class positional `SchedulerQueueDepth` and `PendingScheduledMessageCount` right after `BusQueueDepth`, and excludes `q_scheduler` from discovered user `Endpoints`.
    - Monitoring WebUI (`monitoring.html`) displays scheduled KPI counts and a Scheduled Messages tab with Cancel action (disabled in `ReadOnlyMode`).
12. **AC-12 (Zero-Docker `ITestHarness` Virtual-Time Support):** With `AddServiceBrokerTestHarness(...)` and a virtual `TimeProvider` (e.g., `ManualTimeProvider`), `ITestHarness` exposes `harness.Scheduled` (`IScheduledMessageList`), `harness.GetPendingScheduledMessageCount()`, and `harness.Bus` (`IBus : IMessageScheduler`). Scheduled Sends, scheduled Publishes, `CancelScheduledAsync`, `SendContext.ScheduledEnqueueTime`, and atomic consume-and-schedule execute deterministically as virtual time advances, recording entries in `harness.Scheduled`, `harness.Sent`, `harness.Published`, and `harness.Consumed`.
13. **AC-13 (Scale & Zero Dialog Leaks):** Scheduling 500 concurrent timers against real SQL Server delivers all 500 messages via `DialogTimer` with zero polling queries, zero open/leaked dialogs remaining in `sys.conversation_endpoints` for `//servicebroker.net/services/system/scheduler`, and zero residual rows in `[sb].[ScheduledMessages]` (under default `DeleteCompletedScheduledMessages = true`).
14. **AC-14 (Documentation Completeness):** All 6 `README.md` files (root, `Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`) accurately document `IMessageScheduler`, `IBus`/`ConsumeContext` scheduling, `SendContext.ScheduledEnqueueTime`, Management endpoints, `ITestHarness.Scheduled`, and transactional EF Core Outbox & Inbox scheduling with zero broken links and LF line endings.
15. **AC-15 (Packaging & Architecture Guards):**
    - All 5 packable libraries (`Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`) build and pack cleanly in `Release` with `<EnablePackageValidation>true</EnablePackageValidation>` and zero warnings.
    - `ArchitectureGuardTests` remain 100% green: zero `WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`, acyclic layered namespace DAGs in `Service`, `Testing`, and `EntityFrameworkCore`, and zero `SqlClient` outside `Service`.

---

## 3. Architectural Decisions & Trade-Offs

### Q1. Clean Public API Evolution (No Binary Compatibility Constraint)
- **First-Class Interface Inheritance:**
  - `IBus : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler`
  - `ConsumeContext : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler`
  - `ClientBus` and `ClientConsumeContext<TMessage>` implement `IMessageScheduler` directly; `ScopedMessageScheduler` delegates cleanly without extra accessor state.
- **`IMessageScheduler` Signature:**
  - `ScheduleSendAsync` accepts `Action<SendContext<TMessage>>? configure = null` (matching `ISendEndpoint.SendAsync`), with both `DateTimeOffset scheduledEnqueueTime` and `TimeSpan delay` overloads.
  - `SchedulePublishAsync` accepts `Action<PublishContext<TMessage>>? configure = null` (matching `IPublishEndpoint.PublishAsync` because `PublishContext<TMessage>` inherits from `SendContext`, not `SendContext<TMessage>`), with symmetric `DateTimeOffset scheduledEnqueueTime` **and** `TimeSpan delay` overloads.
  - All cancellation parameters are named `CancellationToken cancellationToken = default`.
- **`PipelineOverviewDto` Clean Positional Parameters:** Add `long SchedulerQueueDepth` and `long PendingScheduledMessageCount` directly into the primary constructor right after `long BusQueueDepth` (no secondary `init` property workaround).
- **`ITestHarness` Clean Probe Surface:** Add `IScheduledMessageList Scheduled { get; }` (with `ScheduledMessageRecord`) and `int GetPendingScheduledMessageCount()` directly to `ITestHarness`.
- **`SendContext`:** Add `public DateTimeOffset? ScheduledEnqueueTime { get; set; }`, automatically inherited by `SendContext<TMessage>` and `PublishContext<TMessage>`.
- **Required DI Dependencies (No Nullable Workarounds):** `MessageSettlementProcessor` requires non-null `IScheduledMessageService`; `PipelineDiagnosticsService` requires non-null `IScheduledMessageStore`.

### Q2. Topology Naming, Dedicated Contract & Schema Version (`1` -> `2`)
- **Dedicated Scheduler Contract (`//servicebroker.net/v1/contracts/scheduler`):** Mirrors `RetryContractUri` (`controlUri SENT BY INITIATOR`) rather than reusing `RetryContractUri`, maintaining clean catalog separation between Tier 2 internal retries (`q_retry`) and public user schedules (`q_scheduler`), explicit `GRANT VIEW DEFINITION`, and `ADR-002` contract immutability.
- **Schema Version Bump (`TopologyModel.CurrentSchemaVersion = 2`):**
  - Aligns with Guardrail #5 (versioned idempotent DDL).
  - Existing v1 databases running `AutoCreate` upgrade idempotently: `VerifyExistingSchemaCompatibilityAsync` allows `existingMaxVersion <= 2`, `ExecuteProvisioningDdlAsync` creates the new v2 objects, and `UpsertSchemaVersionAsync` compares `currentBrokerGuid` against the latest existing `SchemaVersions` row (`SELECT TOP (1) [ServiceBrokerGuid] FROM [sb].[SchemaVersions] ORDER BY [Version] DESC`) before inserting `Version = 2` so `NEW_BROKER` is still detected even across a v1 -> v2 upgrade.
  - Existing v1 databases running `ValidateOnly` fail fast with `TopologyValidationException` listing the missing v2 objects and `SCHEMA VERSION:2` until the DBA runs the updated offline script.
  - Affected existing test: `TopologyModelAndScriptGeneratorTests.BuildProducesCanonicalObjectNamesAndSortedEndpoints` (counts update: `Contracts` 3->4, `MetadataTables` 4->5, `Queues` 7->8, `Services` 7->8). `TopologyProvisioningIntegrationTests` already references `TopologyModel.CurrentSchemaVersion` symbolically.

### Q3. Native SQL Server Schema, Deadlock-Free Cancel-vs-Fire & Retention
- **Schema (`[sb].[ScheduledMessages]`):** Uses `DATETIME2(3)` for UTC timestamps (`ScheduledEnqueueTimeUtc`, `CreatedAtUtc`, `DispatchedAtUtc`), matching every other `[sb].*` metadata table (`SchemaVersions`, `Subscriptions`, `DialogPool`, `DelayedRetryState`), mapped to `DateTimeOffset` (UTC offset `TimeSpan.Zero`) in C# DTOs.
- **Deadlock-Free Atomic Cancel-vs-Fire (PK-First Lock Ordering):**
  - Naive `DELETE ... WHERE [ConversationHandle] = @handle` (Wakeup) racing against `DELETE ... WHERE [TokenId] = @tokenId` (Cancel) acquires locks in opposite index order (`UQ(ConversationHandle) -> PK(TokenId)` vs `PK(TokenId) -> UQ(ConversationHandle)`), risking SQL 1205 deadlocks.
  - **Fix:** `ClaimForDispatchAsync` first resolves `SELECT @tokenId = [TokenId] FROM [sb].[ScheduledMessages] WHERE [ConversationHandle] = @handle AND [Status] = 0;` (short `S` lock released immediately in `READ COMMITTED`), then executes the atomic `DELETE`/`UPDATE ... WHERE [TokenId] = @tokenId AND [Status] = 0`. Both Wakeup and Cancel lock clustered `PK(TokenId)` first before updating non-clustered indexes -> **zero lock-order inversion deadlocks** and **strict single-winner atomicity**.
- **Dialog Lifecycle (Zero `WITH CLEANUP`):**
  - Self-dialog opened via `BEGIN DIALOG CONVERSATION ... FROM SERVICE [//servicebroker.net/services/system/scheduler] TO SERVICE N'//servicebroker.net/services/system/scheduler', 'CURRENT DATABASE' ON CONTRACT [//servicebroker.net/v1/contracts/scheduler] WITH ENCRYPTION = OFF` (`OQ-04`, `ADR-008`), followed by `BEGIN CONVERSATION TIMER (@handle) TIMEOUT = @delaySeconds`.
  - Both Wakeup and Cancel close the handle with `TryEndConversationIgnoringDialogErrorsAsync` (standard `END CONVERSATION @handle`, never `WITH CLEANUP`). If a `DialogTimer` fires milliseconds after Cancel already ended the dialog, `ClaimForDispatchAsync` returns `null`, zero dispatch occurs, and the worker ignores already-ended dialog errors cleanly.
- **Retention Strategy (`SqlServerTransportOptions.DeleteCompletedScheduledMessages = true`):**
  - Default `true`: atomic `DELETE ... OUTPUT DELETED.*` on dispatch/cancel prevents unbounded table growth without introducing any background polling cleanup table scan (`ADR-001`).
  - Opt-in `false`: atomic `UPDATE ... SET [Status] = 1, [DispatchedAtUtc] = @nowUtc` (dispatch) / `SET [Status] = 2` (cancel) preserves rows for operator auditing.

### Q4. Delay, Past/Zero Time, Clock Skew & TTL Semantics
- **Upper Bound:** `MaxScheduleDelay = TimeSpan.FromSeconds(int.MaxValue)` (`2,147,483,647` seconds). Values above throw `ArgumentOutOfRangeException` on the client and `ServiceBrokerConfigurationException` (`StatusCode.InvalidArgument`) on the server.
- **Past or Zero Delay (`scheduledUtc <= nowUtc` / `delay <= TimeSpan.Zero`):**
  - Client dispatches immediately through the standard `Send`/`Publish` path (or `AtomicOutgoingBuffer.AddSend`/`AddPublish` inside a consumer, or immediate `OutboxMessage` row under `UseBusOutbox()`) and returns `ScheduledMessageHandle(Guid.CreateVersion7(), envelope.MessageId, nowUtc)`. Calling `CancelScheduledAsync(handle.TokenId)` returns `false` because the message was already dispatched (or not tracked as scheduled).
  - Server also handles clock skew gracefully: if `Math.Ceiling((scheduledUtc - serverNowUtc).TotalSeconds) <= 0`, `ScheduledMessageService` dispatches immediately on the active SQL transaction without inserting a timer row.
  - Positive delays on SQL Server round up via `Math.Ceiling` to `>= 1` second (`BEGIN CONVERSATION TIMER TIMEOUT >= 1`). In `ITestHarness`, `TimeProvider.CreateTimer` honors exact `TimeSpan` resolution.
- **TTL Alignment (`EnvelopeFactory`):** When `SendContext.TimeToLive` is set and `SendContext.ScheduledEnqueueTime` is in the future, `ExpiresAt = scheduledUtc + TimeToLive` so messages do not expire while waiting for their scheduled time.

### Q5. DI Lifetimes & First-Class Feature #2 Transactional Outbox/Inbox Scheduling
- **`IMessageScheduler` Lifetime:** Registered **Scoped** (`services.AddScoped<IMessageScheduler, ScopedMessageScheduler>()`), matching `IPublishEndpoint` and `ISendEndpointProvider` (safe under `ValidateScopes = true`).
  - `ScopedMessageScheduler` is a razor-thin delegator matching `ScopedPublishEndpoint` and `ScopedSendEndpointProvider` — inside `IConsumer<T>`, it forwards directly to `accessor.Current` (which is `ConsumeContext : IMessageScheduler`); outside a consumer scope, it forwards to `IScopedClientDispatcher` with `scopedProvider`. No `ConsumeContextAccessor.CurrentOutgoingBuffer` is needed.
  - From singleton services (`BackgroundService`, etc.), call `IBus.Schedule*` / `IBus.CancelScheduledAsync` directly (or use `SendContext.ScheduledEnqueueTime`).
- **First-Class EF Core Outbox & Inbox Scheduling (`UseBusOutbox()` & `UseEntityFrameworkInbox<TDbContext>()`):**
  - `OutboxMessage` gains `ScheduleTokenId` (`Guid?`, indexed via `IX_OutboxMessages_ScheduleTokenId`) and `ScheduledEnqueueTimeUtc` (`DateTime?`).
  - Under `UseBusOutbox()`, `IMessageScheduler` is replaced with `OutboxMessageScheduler<TDbContext>`, staging scheduled rows atomically alongside domain writes in `SaveChangesAsync()` and handling all 3 cancellation stages (unsaved in change tracker -> committed pending/unlocked in `OutboxMessages` -> already delivered to broker).
  - Under `UseEntityFrameworkInbox<TDbContext>()`, `ClientConsumeContext<TMessage>` and `BufferedSendEndpoint` capture scheduled messages into `CurrentSink` (`EfCoreBrokerOutgoingSink`) in the same EF Core transaction as `InboxState` and domain state, and support same-attempt `CancelScheduledAsync(tokenId)` via `IBrokerOutgoingSink.TryRemoveScheduled(tokenId)`.
  - `OutboxDeliveryBatcher` isolates scheduled rows (`ScheduledEnqueueTimeUtc is not null`) into single-item chunks so immediate rows still batch contiguously while `OutboxDeliveryService` dispatches scheduled rows via `IRawBrokerTransportDispatcher.ScheduleRawAsync`.

### Q6. SQL Server Version Policy
- **Project Policy:** If a feature requires capabilities missing in SQL Server 2019/2022, drop support for SQL Server 2019/2022 and target the latest release.
- **Feature #03 Assessment:** Every primitive used by Feature #03 (`BEGIN DIALOG CONVERSATION`, `BEGIN CONVERSATION TIMER`, `WAITFOR (RECEIVE ...)`, PK-first `DELETE/UPDATE ... OUTPUT`, `DATETIME2(3)`) is universal native SQL Server Service Broker functionality available identically in SQL Server 2022 and SQL Server 2025 with zero legacy workarounds. Therefore `SqlServerTestFixture` remains on `mcr.microsoft.com/mssql/server:2022-latest` for Feature #03; no container image bump is required.

---

## 4. Database Schema (`[sb].[ScheduledMessages]`)

| Column | SQL Type | Null | Constraints / Notes |
| :--- | :--- | :---: | :--- |
| `TokenId` | `UNIQUEIDENTIFIER` | No | `PK_{schema}_ScheduledMessages` Clustered PK (UUIDv7) |
| `ConversationHandle` | `UNIQUEIDENTIFIER` | No | `UQ_{schema}_ScheduledMessages_ConversationHandle` Unique Nonclustered |
| `OperationKind` | `TINYINT` | No | `0` = `Send`, `1` = `Publish` |
| `TargetEndpoint` | `NVARCHAR(128)` | Yes | Validated endpoint slug for `Send`; `NULL` for `Publish` |
| `PartitionKey` | `NVARCHAR(256)` | Yes | Optional FIFO partition key |
| `MessageTypesJson` | `NVARCHAR(MAX)` | Yes | JSON `string[]` of URN types for `Publish`; `NULL` for `Send` |
| `EnvelopeJsonUtf8` | `VARBINARY(MAX)` | No | Canonical v1.0 UTF-8 JSON `MessageEnvelope` |
| `ScheduledEnqueueTimeUtc` | `DATETIME2(3)` | No | Normalized UTC target enqueue timestamp |
| `Status` | `TINYINT` | No | `DEFAULT (0)` (`0` = `Pending`, `1` = `Dispatched`, `2` = `Cancelled`) |
| `CreatedAtUtc` | `DATETIME2(3)` | No | UTC timestamp when scheduled |
| `DispatchedAtUtc` | `DATETIME2(3)` | Yes | UTC timestamp when dispatched (populated when `DeleteCompletedScheduledMessages = false`) |

Indexes:
- `PK_{schema}_ScheduledMessages` — Clustered `([TokenId])`
- `UQ_{schema}_ScheduledMessages_ConversationHandle` — Unique Nonclustered `([ConversationHandle])`
- `IX_{schema}_ScheduledMessages_Status_ScheduledEnqueueTimeUtc` — Nonclustered `([Status], [ScheduledEnqueueTimeUtc] ASC) INCLUDE ([TokenId], [OperationKind], [TargetEndpoint], [PartitionKey], [CreatedAtUtc], [DispatchedAtUtc])`

---

## 5. DI Lifetimes & Layered Namespace Compliance

### `ServiceBroker.Net.Service` Registrations (`AddServiceBrokerService`)
| Service | Lifetime | Namespace |
| :--- | :--- | :--- |
| `IScheduledMessageStore` (`SqlScheduledMessageStore`) | `Singleton` | `Persistence` |
| `IScheduledMessageService` (`ScheduledMessageService`) | `Singleton` | `Broker` |
| `ScheduledMessageWorker` (+ `IHostedService` forwarding) | `Singleton` | `Broker` |
| `ScheduledMessageManagementService` | `Singleton` | `Management` |

### `ServiceBroker.Net.Client` Registrations (`AddServiceBrokerClient`)
| Service | Lifetime | Namespace |
| :--- | :--- | :--- |
| `IMessageScheduler` (`ScopedMessageScheduler`) | `Scoped` | `Runtime` |

### `ServiceBroker.Net.EntityFrameworkCore` Registrations (when `UseBusOutbox()` is enabled)
| Service | Lifetime | Namespace |
| :--- | :--- | :--- |
| `IMessageScheduler` (`OutboxMessageScheduler<TDbContext>`) | `Scoped` | `Runtime` |

All new types obey existing `ArchitectureGuardTests` layered namespace DAGs with **zero** new cross-layer edges.

---

## 6. Execution Rules & 7-Wave Breakdown

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–6 MUST run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --filter TestCategory=Unit` (plus markdown/LF checks in Wave 5).
3. **Final Gate & Parallel Dual Review (Wave 7):** Audit XML docs and Wave 5's `README.md`s, run Release build + `dotnet pack --configuration Release --no-build` across all 5 packable packages, LF check, full Unit tests (and SQL Server Integration tests when Docker is available), then parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major).
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-abstractions-and-proto.md`](./wave-1-abstractions-and-proto.md) | `dotnet-implementer` (sequential) | `IMessageScheduler`, `ScheduledMessageHandle`, `SendContext.ScheduledEnqueueTime`, Management DTOs, Diagnostics/Metrics, additive `broker.proto`, Wave 1 unit tests. | Format + Build + Pack check + Unit tests |
| **Wave 2** | [`wave-2-service-topology-store-worker-grpc-and-management.md`](./wave-2-service-topology-store-worker-grpc-and-management.md) | `dotnet-implementer` (sequential) | `PipelineOverviewDto` positional props, Schema v2 topology/DDL/grants/`NEW_BROKER`, `SqlScheduledMessageStore`, `ScheduledMessageService`, `ScheduledMessageWorker`, required DI constructors, `MessageSettlementProcessor` `downstream_schedules`, gRPC RPCs, Management API + WebUI, Wave 2 unit tests. | Format + Build + Unit tests |
| **Wave 3** | [`wave-3-client-scheduler-and-testing-harness.md`](./wave-3-client-scheduler-and-testing-harness.md) | `dotnet-implementer` (sequential) | `IBus`/`ConsumeContext : IMessageScheduler`, `IBrokerGrpcTransport` & gRPC mapper, `IScopedClientDispatcher`, `ClientBus`, `ClientConsumeContext`, thin `ScopedMessageScheduler`, `AtomicOutgoingBuffer` schedules, `SendContext.ScheduledEnqueueTime` routing, TTL alignment, `ITestHarness.Scheduled` + `GetPendingScheduledMessageCount()` + `InMemoryMessageScheduler`, Wave 3 unit tests. | Format + Build + Unit tests |
| **Wave 4** | [`wave-4-transactional-outbox-and-inbox-scheduling.md`](./wave-4-transactional-outbox-and-inbox-scheduling.md) | `dotnet-implementer` (sequential) | `Client.Extensibility` scheduling seams, `Outbox.Abstractions` scheduling/cancel contracts, `OutboxMessage` schema columns + index + lock strategies, `OutboxDeliveryBatcher`/`OutboxDeliveryService` `ScheduleRawAsync`, `OutboxMessageScheduler<TDbContext>` 3-stage cancel, `UseEntityFrameworkInbox<TDbContext>()` sink capture, Wave 4 unit tests. | Format + Build + Unit tests |
| **Wave 5** | [`wave-5-documentation-and-readmes.md`](./wave-5-documentation-and-readmes.md) | `dotnet-implementer` (sequential) | Update all 6 `README.md` files (root, `Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`) for Feature #3. | Link/LF check + Format + Build |
| **Wave 6** | [`wave-6-tests-and-architecture-guards.md`](./wave-6-tests-and-architecture-guards.md) | `dotnet-implementer` (sequential) | Full unit test matrix, 9-scenario real SQL Server Testcontainers integration suite (incl. transactional Outbox & Inbox scheduling end-to-end), `ArchitectureGuardTests`. | Format + Build + Unit (+ Integration if Docker online) |
| **Wave 7** | [`wave-7-packaging-verification-and-review.md`](./wave-7-packaging-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | XML doc/README audit, Release gate + all-5 `.nupkg` package validation verification, LF check, parallel dual review + up to 3 fix rounds, roadmap status update. | Full gate + Dual `PASS` |
