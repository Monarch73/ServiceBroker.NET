# Wave 3 — `IBus`/`ConsumeContext` Scheduling, Client Scheduler, `SendContext.ScheduledEnqueueTime` & `ITestHarness`

## Goal

Evolve `IBus`, `ConsumeContext`, and `ITestHarness` cleanly as first-class scheduling surfaces, implement client-side message scheduling and cancellation in `ServiceBroker.Net.Client` (including transparent `SendContext.ScheduledEnqueueTime` routing, atomic consume-and-schedule, and TTL alignment), and provide deterministic virtual-time scheduling and observation probes in `ServiceBroker.Net.Testing`.

---

## Part A — Clean `Abstractions` Interface Evolution

1. **`src/ServiceBroker.Net.Abstractions/Messaging/IBus.cs` (edit):**
   - Evolve to `public interface IBus : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler`.
2. **`src/ServiceBroker.Net.Abstractions/Messaging/ConsumeContext.cs` (edit):**
   - Evolve to `public interface ConsumeContext : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler`.

---

## Part B — Client Transport Extensions (`ServiceBroker.Net.Client/Transport/`)

1. **`ScheduledTransportOperationKind.cs` (new internal enum):** `Send = 1`, `Publish = 2`.
2. **`ScheduledTransportMessage.cs` (new internal sealed record):**
   - `(Guid TokenId, ScheduledTransportOperationKind OperationKind, OutgoingTransportMessage Message, DateTimeOffset ScheduledEnqueueTimeUtc)`.
3. **`ScheduledTransportResult.cs` (new internal sealed record):**
   - `(Guid TokenId, Guid MessageId, DateTimeOffset ScheduledEnqueueTimeUtc)`.
4. **`IBrokerGrpcTransport.cs` (edit):**
   - Add `Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken);`
   - Add `Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken);`
5. **`DeliverySettlementRequest.cs` (edit):**
   - Add optional `IReadOnlyList<ScheduledTransportMessage>? DownstreamSchedules = null` to record and `DeliverySettlementRequest.Ack(...)`.
6. **`GrpcProtoMapper.cs` (edit):**
   - Add `ToProtoScheduled(ScheduledTransportMessage)`, `ToScheduleMessageRequest(ScheduledTransportMessage)`, `ToScheduledTransportResult(ScheduleMessageResponse)`.
   - In `ToSettlementFrame`: map `settlement.DownstreamSchedules` onto `ack.DownstreamSchedules`.
7. **`GrpcBrokerTransport.cs` (edit):**
   - Implement `ScheduleMessageAsync` and `CancelScheduledMessageAsync` via `ExecuteUnaryRpcAsync` (propagating W3C trace headers and translating `RpcException`).

---

## Part C — Client Runtime & DI (`ServiceBroker.Net.Client/Runtime/` & Root)

1. **`ScheduleDelayPolicy.cs` (new internal static class):**
   - `public static readonly TimeSpan MaxScheduleDelay = TimeSpan.FromSeconds(int.MaxValue);`
   - `ValidateAndClassify(DateTimeOffset scheduledEnqueueTime, TimeProvider timeProvider, out DateTimeOffset scheduledUtc, out bool isFuture)`:
     - Normalizes `scheduledUtc = scheduledEnqueueTime.ToUniversalTime()`.
     - Computes `delay = scheduledUtc - timeProvider.GetUtcNow()`.
     - Throws `ArgumentOutOfRangeException` if `delay > MaxScheduleDelay`.
     - Sets `isFuture = delay > TimeSpan.Zero`.
   - `ValidateDelay(TimeSpan delay, TimeProvider timeProvider)` -> computes `nowUtc.Add(delay)` after rejecting `delay > MaxScheduleDelay` with `ArgumentOutOfRangeException` (negative/zero delays normalize to `nowUtc` -> immediate dispatch).
2. **`EnvelopeFactory.cs` (edit):**
   - Compute `DateTimeOffset effectiveEnqueueTime = context.ScheduledEnqueueTime is { } sched && sched.ToUniversalTime() > now ? sched.ToUniversalTime() : now;`.
   - Compute `ExpiresAt = context.TimeToLive is { } ttl ? effectiveEnqueueTime.Add(ttl) : null;`.
   - If `effectiveEnqueueTime > now`: set `headers[ServiceBrokerHeaders.ScheduledEnqueueTime] = effectiveEnqueueTime.ToString("O", CultureInfo.InvariantCulture);`.
3. **`AtomicOutgoingBuffer.cs` (edit):**
   - Add `private List<ScheduledTransportMessage>? _schedules;`.
   - Add `AddScheduled(ScheduledTransportMessage scheduled)` (enforces `MaxBatchPayloadBytes` using `scheduled.Message.EnvelopeJsonUtf8.Length`).
   - Add `bool TryRemoveScheduled(Guid tokenId)` (removes matching buffered entry and decrements `_totalBufferedBytes` — supports same-attempt cancel before ACK).
   - Add `SnapshotSchedules()` and pass schedules into `DeliverySettlementRequest.Ack(...)` in `CreateAckSettlement(...)`.
   - Clear `_schedules` in `Clear()`.
4. **`IScopedClientDispatcher.cs` & `OutgoingMessageDispatcher.cs` (edit):**
   - Extend `IScopedClientDispatcher` with:
     - `ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, IServiceProvider? activeScopeProvider = null, CancellationToken cancellationToken = default) where TMessage : class`
     - `ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, IServiceProvider? activeScopeProvider = null, CancellationToken cancellationToken = default) where TMessage : class`
     - `SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure = null, IServiceProvider? activeScopeProvider = null, CancellationToken cancellationToken = default) where TMessage : class`
     - `SchedulePublishAsync<TMessage>(TimeSpan delay, TMessage message, Action<PublishContext<TMessage>>? configure = null, IServiceProvider? activeScopeProvider = null, CancellationToken cancellationToken = default) where TMessage : class`
     - `CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default)`
   - Implement in `OutgoingMessageDispatcher` (using `TimeProvider`, `ScheduleDelayPolicy`, `OutgoingMessagePipeline.ExecuteSingleWithResultAsync`, throwing `InvalidOperationException` if a filter suppresses terminal execution):
     - `isFuture` -> `_transport.ScheduleMessageAsync(...)` + `ServiceBrokerMetrics.RecordMessageScheduled(...)` -> `ScheduledMessageHandle(tokenId, messageId, scheduledUtc)`.
     - `!isFuture` -> `_transport.SendAsync(...)`/`PublishAsync(...)` + normal sent/published metric -> `ScheduledMessageHandle(tokenId, messageId, nowUtc)`.
     - `CancelScheduledAsync`: `Guid.Empty` -> `false`; otherwise `_transport.CancelScheduledMessageAsync(tokenId, ct)` + `RecordScheduledMessageCancelled(Components.Client)` when `true`.
5. **`ClientBus.cs` (edit):**
   - Implement all 5 `IMessageScheduler` methods by delegating directly to `_dispatcher` (with `activeScopeProvider: null`).
6. **`ClientConsumeContextOfT.cs` (edit):**
   - Implement all 5 `IMessageScheduler` methods directly on `ClientConsumeContext<TMessage>`:
     - Applies ambient correlation (`CorrelationId`/`CausationId`/`ConversationId`), validates via `ScheduleDelayPolicy`, runs `_pipeline.ExecuteSingleWithResultAsync(...)` (throwing `InvalidOperationException` if short-circuited), generates UUIDv7 `tokenId`.
     - `isFuture` -> buffers onto `_outgoingBuffer.AddScheduled(...)` (Wave 4 routes to `_accessor.CurrentSink` when `UseEntityFrameworkInbox<TDbContext>()` is active).
     - `!isFuture` -> routes via normal immediate buffer path (`_outgoingBuffer.AddSend`/`AddPublish`, or `CurrentSink` when active).
     - `CancelScheduledAsync(Guid tokenId, CancellationToken ct)`:
       - `Guid.Empty` -> `false`.
       - If `_outgoingBuffer.TryRemoveScheduled(tokenId)` -> return `true`.
       - Otherwise fall through to `_dispatcher.CancelScheduledAsync(tokenId, ct)` (cross-transaction cancellation).
   - (Inject `IScopedClientDispatcher` / `TimeProvider` from `MessageDispatcher` into `ClientConsumeContext<TMessage>`.)
7. **`ScopedMessageScheduler.cs` (new internal sealed class : `IMessageScheduler`):**
   - Razor-thin delegator matching `ScopedPublishEndpoint` and `ScopedSendEndpointProvider` (zero `ConsumeContextAccessor.CurrentOutgoingBuffer`!):
     - Primary constructor: `(IServiceProvider scopedProvider, ConsumeContextAccessor accessor, IScopedClientDispatcher dispatcher)`.
     - If `accessor.Current is { } current` -> delegates directly to `current`.
     - Otherwise -> delegates directly to `dispatcher` passing `activeScopeProvider: scopedProvider`.
8. **Transparent `SendContext.ScheduledEnqueueTime` Routing:**
   - **`BrokerSendEndpoint.cs`:**
     - `SendInternalAsync`: check `prepared.Context.ScheduledEnqueueTime` via `ScheduleDelayPolicy`; if `isFuture`, call `_transport.ScheduleMessageAsync(...)` + `RecordMessageScheduled`; else normal `_transport.SendAsync(...)`.
     - `SendBatchAsync`: preserve single atomic `SendBatchAsync` RPC when no item has future `ScheduledEnqueueTime`; if any item has future `ScheduledEnqueueTime`, dispatch immediate items via `SendBatchAsync` and schedule future items via `ScheduleMessageAsync`.
   - **`OutgoingMessageDispatcher.cs`:** symmetric support for `PublishAsync` and `PublishBatchAsync` when `PublishContext.ScheduledEnqueueTime` is in the future.
   - **`ClientConsumeContextOfT.cs` & `BufferedSendEndpoint.cs`:**
     - Inside `PublishInternalAsync` / `SendInternalAsync`: check `prepared.Context.ScheduledEnqueueTime` via `ScheduleDelayPolicy`.
     - If `isFuture`: buffer onto `state.Buffer.AddScheduled(...)` (Wave 4 enhances this to capture into `CurrentSink` once `IBrokerOutgoingSink` gains scheduling fields).
     - If `!isFuture`: keep existing behavior (`CurrentSink` if active, else `Buffer.AddSend`/`AddPublish`).
9. **`ServiceBrokerClientServiceCollectionExtensions.cs` (edit):**
   - Pass `TimeProvider` to `OutgoingMessagePipeline` / `BrokerSendEndpoint` / `OutgoingMessageDispatcher` as needed.
   - Register `services.AddScoped<IMessageScheduler, ScopedMessageScheduler>();`.

---

## Part D — First-Class Zero-Docker Virtual-Time Testing (`ServiceBroker.Net.Testing`)

1. **New Public Probe Types (`src/ServiceBroker.Net.Testing/`):**
   - `ScheduledMessageRecord.cs` (public sealed record):
     - `(Guid TokenId, Guid? MessageId, string? EndpointName, string? MessageType, IReadOnlyList<string> MessageTypes, string? PartitionKey, object? Message, MessageEnvelope? Envelope, DateTimeOffset ScheduledEnqueueTimeUtc, DateTimeOffset Timestamp, bool FromConsumerAck)`
   - `IScheduledMessageList.cs` (public interface): `IMessageProbeList<ScheduledMessageRecord>`
2. **Internal Observation (`src/ServiceBroker.Net.Testing/Observation/`):**
   - `ScheduledMessageList.cs` (internal sealed class : `MessageProbeListBase<ScheduledMessageRecord>, IScheduledMessageList`).
   - `IInMemoryBrokerObserver.cs` (edit): add `void OnScheduled(ScheduledTransportMessage message, MessageEnvelope? envelope, bool fromConsumerAck);`.
   - `InMemoryBrokerObserver.cs` (edit): inject `ScheduledMessageList` and implement `OnScheduled(...)`.
3. **`ITestHarness.cs` & `Runtime/ServiceBrokerTestHarness.cs` (edit):**
   - Add `IScheduledMessageList Scheduled { get; }` (populated via `ScheduledMessageList`).
   - Add `int GetPendingScheduledMessageCount()` delegating to `_state.PendingScheduledCount`.
4. **Virtual-Time Scheduler (`src/ServiceBroker.Net.Testing/Transport/`):**
   - `InMemoryMessageScheduler.cs` (new internal sealed class : `IAsyncDisposable`):
     - Keyed by `Guid tokenId`, backed by `TimeProvider.CreateTimer(...)` and `Lock _gate` (mirrors `InMemoryDelayedRedeliveryScheduler`, invoking `timer.Change(...)` outside `_gate` to avoid deadlock on synchronous virtual-clock callbacks).
     - Exposes `public int PendingCount` (snapshot under `_gate`).
     - `Schedule(ScheduledTransportMessage item, bool fromConsumerAck, Action<ScheduledTransportMessage, bool> dispatchCallback)`:
       - `delay <= TimeSpan.Zero` -> invoke `dispatchCallback` immediately (not stored in `_pending` so `TryCancel` returns `false`).
       - `delay > TimeSpan.Zero` -> store in `_pending[item.TokenId]`, arm timer.
     - `bool TryCancel(Guid tokenId)`: atomically removes from `_pending` and disposes `ITimer` outside `_gate`; returns `true` iff pending.
     - `OnTimerFired(Guid tokenId)`: atomically removes from `_pending` (if not cancelled/disposed), disposes `ITimer`, invokes `dispatchCallback`.
     - `DisposeAsync()`: disposes all remaining timers cleanly.
   - `InMemoryBrokerState.cs` (edit):
     - Add `InMemoryMessageScheduler _messageScheduler` and `public int PendingScheduledCount => _messageScheduler.PendingCount;`.
     - Add `ScheduleMessage(ScheduledTransportMessage message)` -> validates size, notifies `_observer.OnScheduled(...)`, schedules callback calling `EnqueueSentMessage` or `EnqueuePublishedMessage`, returns `ScheduledTransportResult`.
     - Add `CancelScheduledMessage(Guid tokenId)` -> returns `_messageScheduler.TryCancel(tokenId)`.
     - Update `ProcessAck`: validate sizes of `settlement.DownstreamSchedules` if non-empty, notify `_observer.OnScheduled(..., fromConsumerAck: true)`, and schedule each via `_messageScheduler` with `fromConsumerAck: true`.
     - Dispose `_messageScheduler` in `DisposeAsync`.
   - `InMemoryBrokerGrpcTransport.cs` (edit):
     - Implement `ScheduleMessageAsync` and `CancelScheduledMessageAsync` delegating to `_state`.

---

## Part E — Wave 3 Unit Tests

1. Update the 4 existing test stubs for `IMessageScheduler` inheritance on `IBus` and `ConsumeContext`:
   - `src/ServiceBroker.Net.Tests/Unit/ClientScopedDispatcherUnitTests.cs` (`DecoratingBus`, `RecordingConsumeContext`)
   - `src/ServiceBroker.Net.Tests/Unit/ClientDispatcherAndBufferUnitTests.cs` (`SentinelConsumeContext`)
   - `src/ServiceBroker.Net.Tests/Unit/Outbox/StubConsumeContext.cs` (`StubConsumeContext`)
2. Add `src/ServiceBroker.Net.Tests/Unit/ClientMessageSchedulerTests.cs` using `ITestHarness` + `ManualTimeProvider`:
   - Scheduled Send & Publish via `IMessageScheduler`, `IBus`, and `ConsumeContext` do not deliver before virtual time advances, are immediately observable in `harness.Scheduled` with `GetPendingScheduledMessageCount() > 0`, and deliver exactly at due time (`GetPendingScheduledMessageCount() == 0`).
   - `CancelScheduledAsync` before fire returns `true` and prevents delivery; cancel after fire or duplicate cancel returns `false`.
   - Past/zero delay dispatches immediately and `CancelScheduledAsync` returns `false`.
   - Delay `> TimeSpan.FromSeconds(int.MaxValue)` throws `ArgumentOutOfRangeException`.
   - `SendContext.ScheduledEnqueueTime` works on `IBus`, `ISendEndpoint`, `IPublishEndpoint`, `ConsumeContext`, and batch methods.
   - `TimeToLive` computes `ExpiresAt = scheduledUtc + TimeToLive` (does not expire prematurely while waiting for scheduled time) and sets `sb-scheduled-enqueue-time`.
   - Atomic consume-and-schedule: consumer success schedules with propagated `CorrelationId`/`CausationId`; consumer throw discards schedule; same-attempt `CancelScheduledAsync` removes buffered schedule locally; cross-transaction `CancelScheduledAsync` inside consumer delegates to broker transport.

---

## Wave 3 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --filter TestCategory=Unit`.
