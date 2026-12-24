# 03 — Public Message Scheduling & Cancellation (`IMessageScheduler`) [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented across `Abstractions`, `Client`, `Service`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`, and `protos` (see execution plan [`docs/fullfeature/3/`](./3/README.md)). |
| **Priority** | **#3** (`v2.1` Adoption Essentials) |
| **Estimated Adoption Multiplier** | **9 / 10** — Almost every business workflow needs delayed commands/events (payment reminders, trial expiry, SLA escalations), and ServiceBroker.NET already has the native SQL `BEGIN CONVERSATION TIMER` engine. |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, `protos/servicebroker/v1/broker.proto`. |
| **Dependencies** | None (foundational for [`07-sagas-and-state-machines.md`](./07-sagas-and-state-machines.md) timeouts and [`13-job-consumers.md`](./13-job-consumers.md)). |
| **Breaking-Change Risk** | Low (additive RPCs, additive optional properties, new `[sb].[ScheduledMessages]` metadata table with `TopologyScriptGenerator` DDL/grants). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

RabbitMQ requires either the `rabbitmq_delayed_message_exchange` plugin or Quartz/Hangfire alongside MassTransit's `UseMessageScheduler`. Today, `ServiceBroker.Net.Service` **already** uses native SQL Server `BEGIN CONVERSATION TIMER` internally for Tier 2 delayed redelivery (`DelayedRetryScheduler` / `DelayedRetryWorker` / `[sb].[DelayedRetryState]`), yet developers have no public API to schedule a message for future delivery or cancel a scheduled message.

---

## 2. Architecture & SQL Service Broker Design

Leverage **native SQL Server Service Broker `BEGIN CONVERSATION TIMER`** — zero table polling!

1. **Dedicated `[sb].[ScheduledMessages]` Metadata Table:**
   - Columns: `TokenId` (`uniqueidentifier PK`), `ConversationHandle` (`uniqueidentifier UNIQUE`), `OperationKind` (`tinyint`: `0=Send`, `1=Publish`), `TargetEndpoint` (`nvarchar(128) NULL`), `PartitionKey` (`nvarchar(256) NULL`), `MessageTypesJson` (`nvarchar(max) NULL`), `EnvelopeJsonUtf8` (`varbinary(max)`), `ScheduledEnqueueTimeUtc` (`datetimeoffset`), `Status` (`tinyint`: `0=Pending`, `1=Dispatched`, `2=Cancelled`), `CreatedAtUtc`, `DispatchedAtUtc`.
   - Indexed on `(Status, ScheduledEnqueueTimeUtc)` for Management API inspection.
2. **Schedule Flow (`ScheduleSend` / `SchedulePublish`):**
   - Begin a dialog targeting the broker's internal scheduler service (or reuse dedicated scheduler service `//servicebroker.net/v1/scheduler`), insert the row into `[sb].[ScheduledMessages]`, and call `BEGIN CONVERSATION TIMER (@handle) TIMEOUT = @delaySeconds` (clamped `>= 1` second, max `int.MaxValue` seconds) inside **one SQL transaction**.
3. **Wakeup Flow (`ScheduledMessageWorker`):**
   - Reuses [`SqlQueueReceiveLoop`](../../src/ServiceBroker.Net.Service/Broker/SqlQueueReceiveLoop.cs) listening on `[sb].[q_scheduler]` for `DialogTimer` system messages.
   - On wakeup, atomically loads the row (`Status = Pending`), dispatches via `IBrokerMessageDispatcher` (`Send` or multicast `Publish`) in the **same SQL transaction**, marks `Status = Dispatched` (or deletes row if configured), and ends the timer conversation cleanly.
4. **Cancel Flow (`CancelScheduled`):**
   - Atomically sets `Status = Cancelled` (or deletes row where `Status = Pending`) and ends the conversation handle cleanly (`END CONVERSATION @handle` — **no** `WITH CLEANUP`!). If already dispatched, returns `cancelled = false`.
5. **Atomic Consume-and-Schedule:**
   - Allow `ConsumeContext` scheduling calls inside `IConsumer<T>` to piggyback on `DeliveryAck` (optional additive field in `broker.proto`) so scheduling a follow-up timer commits atomically with the incoming `RECEIVE`.

---

## 3. Public API, Proto & Schema Changes

### `ServiceBroker.Net.Abstractions`
- `ServiceBroker.Net.Messaging.IMessageScheduler`
  - `Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken ct = default) where TMessage : class`
  - `Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken ct = default) where TMessage : class`
  - `Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken ct = default) where TMessage : class`
  - `Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken ct = default)`
- `ScheduledMessageHandle(Guid TokenId, Guid MessageId, DateTimeOffset ScheduledEnqueueTimeUtc)`
- Optional additive `DateTimeOffset? ScheduledEnqueueTime { get; set; }` on [`SendContext`](../../src/ServiceBroker.Net.Abstractions/Protocol/SendContext.cs) (honored transparently by `SendAsync`/`PublishAsync` when set in the future).

### `protos/servicebroker/v1/broker.proto`
- Additive RPCs on `BrokerService`:
  - `rpc ScheduleMessage (ScheduleMessageRequest) returns (ScheduleMessageResponse);`
  - `rpc CancelScheduledMessage (CancelScheduledMessageRequest) returns (CancelScheduledMessageResponse);`
- Additive `repeated ScheduledOutgoingMessage downstream_schedules = 5;` on `DeliveryAck`.

### Management API (`ServiceBroker.Net.Service`)
- `GET /api/v1/scheduled?maxCount=50` (metadata-only by default, respects `EnablePayloadInspection`).
- `DELETE /api/v1/scheduled/{tokenId}` (respects `ReadOnlyMode`).

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Contracts & Protobuf:**
   - Add `IMessageScheduler`, `ScheduledMessageHandle`, and `SendContext.ScheduledEnqueueTime` in `Abstractions`.
   - Extend `broker.proto` additively.
2. **Wave 2 — Service Topology, Store & Worker:**
   - Add `[sb].[ScheduledMessages]` + `[sb].[q_scheduler]` / scheduler service to `TopologyProvisioner`, `ValidateOnly` validator, and `TopologyScriptGenerator` (plus least-privilege grants).
   - Add `IScheduledMessageStore` / `SqlScheduledMessageStore` (`Persistence`), `ScheduledMessageService` & `ScheduledMessageWorker` (`Broker`), and gRPC RPC handlers (`Grpc`).
   - Add Management API endpoints & overview count metric.
3. **Wave 3 — Client Scheduler & DI:**
   - Implement `ClientMessageScheduler` and register scoped/singleton `IMessageScheduler` in `AddServiceBrokerClient(...)`.
   - Support `ScheduledEnqueueTime` in `OutgoingMessagePipeline` and buffered consume-and-schedule in `ConsumeContext`.
4. **Wave 4 — Tests & Review:**
   - Unit + real SQL Server integration tests (including restart survival & cancellation race) + E2E test + dual read-only review.

---

## 5. Risks & Guardrails

- **Service Restart Survival:** Unlike in-memory timers, `BEGIN CONVERSATION TIMER` persists inside SQL Server and fires cleanly once `ServiceBroker.Net.Service` restarts.
- **No Polling Tables:** `[sb].[ScheduledMessages]` MUST be woken exclusively by `DialogTimer` on `[sb].[q_scheduler]` (never scanned by a periodic polling query).
- **Cancel vs. Fire Race:** Wrap `CancelScheduled` and wakeup dispatch in `WHERE Status = 0` row-level concurrency checks (`@@ROWCOUNT`) so a message can never be both cancelled and dispatched.
- **Clock Skew:** Normalize all `ScheduledEnqueueTime` values to UTC; clamp past/zero delays to immediate send (`<= 0` → normal `Send`/`Publish`, or minimum 1s timer when explicitly requested).
- **Layering:** Keep `SqlScheduledMessageStore` strictly in `Persistence/`; expose via `IScheduledMessageStore` to `Broker/`.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Delay clamping/UTC normalization, `ScheduledEnqueueTime` routing, past-time immediate dispatch, cancel-already-dispatched returns `false`, `TopologyScriptGenerator` emits DDL + grants. |
| **Integration (SQL Server)** | Scheduled Send & Publish fire accurately after delay; survive `Service` host restart; `CancelScheduledAsync` prevents delivery; atomic consume-and-schedule rolls back on consumer throw; concurrent cancel vs. fire executes exactly one outcome. |
| **E2E / Performance** | 500 concurrent timers fire without polling overhead or leaked open dialogs in `sys.conversation_endpoints`. |
