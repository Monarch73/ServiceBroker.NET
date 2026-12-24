# Wave 5 — Documentation & `README.md` Updates

## Goal

Update all 6 repository and NuGet package `README.md` files to document Feature #03 cleanly (first-class `IMessageScheduler`, `IBus` & `ConsumeContext` scheduling, `SendContext.ScheduledEnqueueTime`, Management API `/api/v1/scheduled`, `ITestHarness.Scheduled`, and full transactional EF Core Outbox & Inbox scheduling — with zero `NotSupportedException` caveats).

---

## `README.md` Files to Update

1. **`README.md` (repository root):**
   - Add **Native Message Scheduling & Cancellation (`IMessageScheduler`)** to Core Technical Capabilities (highlighting native SQL Server `BEGIN CONVERSATION TIMER`, zero table polling, host restart survival, atomic consume-and-schedule, and transactional EF Core Outbox/Inbox scheduling).
   - Add a concise **Message Scheduling & Cancellation** quickstart snippet showing `IMessageScheduler` / `IBus.ScheduleSendAsync`, `SchedulePublishAsync`, `CancelScheduledAsync`, `SendContext.ScheduledEnqueueTime`, and atomic consume-and-schedule inside `IConsumer<T>`.
   - Document `GET /api/v1/scheduled` and `DELETE /api/v1/scheduled/{tokenId}` in the Management API summary table, plus Schema v2 (`[sb].[ScheduledMessages]` and `[sb].[q_scheduler]`) where topology objects are listed.
   - Keep all existing badges, links, formatting, and LF line endings intact.
2. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Document `IMessageScheduler`, `ScheduledMessageHandle`, `IBus : IMessageScheduler`, `ConsumeContext : IMessageScheduler`, `SendContext.ScheduledEnqueueTime`, `ServiceBrokerHeaders.ScheduledEnqueueTime`, new Management DTOs (`ScheduledMessageDto`, `ScheduledMessagesResponse`, `CancelScheduledMessageResponse`, `ScheduledMessageOperationKind`, `ScheduledMessageStatus`), and updated positional `PipelineOverviewDto` (`SchedulerQueueDepth`, `PendingScheduledMessageCount`).
3. **`src/ServiceBroker.Net.Client/README.md`:**
   - Document `IMessageScheduler` DI lifetime (`Scoped`, matching `IPublishEndpoint` / `ISendEndpointProvider`) plus direct `IBus` scheduling from singletons and `ConsumeContext` scheduling inside `IConsumer<T>`.
   - Document atomic consume-and-schedule via `DeliveryAck.downstream_schedules`, ambient correlation propagation, same-attempt vs cross-transaction cancellation, past/zero delay immediate dispatch, `MaxScheduleDelay` (`int.MaxValue` seconds), and `TimeToLive` calculation relative to `ScheduledEnqueueTime`.
4. **`src/ServiceBroker.Net.Testing/README.md`:**
   - Add a concise section & code snippet demonstrating zero-Docker virtual-time scheduling & cancellation tests with `ITestHarness`, `harness.Scheduled` (`IScheduledMessageList`), `harness.GetPendingScheduledMessageCount()`, `harness.Bus.Schedule*`, `SendContext.ScheduledEnqueueTime`, and `TimeProvider` advancement.
5. **`src/ServiceBroker.Net.Outbox.Abstractions/README.md`:**
   - Document `OutboxMessageRecord.ScheduleTokenId` & `ScheduledEnqueueTimeUtc`, `IOutboxMessageBuffer.TryRemoveScheduled`, and `IOutboxStore.TryCancelScheduledAsync`.
6. **`src/ServiceBroker.Net.EntityFrameworkCore/README.md`:**
   - Document first-class transactional scheduling across both:
     - `UseBusOutbox()`: `OutboxMessageScheduler<TDbContext>` and future `SendContext.ScheduledEnqueueTime` stage `OutboxMessage` rows committing atomically with domain writes, dispatched via `IRawBrokerTransportDispatcher.ScheduleRawAsync` to native SQL Server `BEGIN CONVERSATION TIMER`, with 3-stage `CancelScheduledAsync` (unsaved change tracker -> committed pending outbox row -> broker timer).
     - `UseEntityFrameworkInbox<TDbContext>()`: `ConsumeContext.ScheduleSendAsync`/`SchedulePublishAsync` and future `SendContext.ScheduledEnqueueTime` capture into `EfCoreBrokerOutgoingSink` in the same EF Core transaction as `InboxState` and domain state, with same-attempt cancellation support.
   - Note the new `OutboxMessage` columns (`ScheduleTokenId`, `ScheduledEnqueueTimeUtc`) and index (`IX_OutboxMessages_ScheduleTokenId`) for EF Core migrations.
7. **`src/ServiceBroker.Net.TestBench/README.md`:**
   - Leave unchanged (no TestBench changes are in scope for Feature #03).

---

## Wave 5 Gate

1. Verify all 6 updated `README.md` files are UTF-8 without BOM, use LF line endings (`HasCrlf=False`, `EndsWithLf=True`), have zero trailing whitespace lines, and have zero broken relative markdown links.
2. Run sequentially:
   - `dotnet --version` (confirm `10.x`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
