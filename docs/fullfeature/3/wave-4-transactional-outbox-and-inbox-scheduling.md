# Wave 4 — First-Class Transactional Outbox & Consumer Inbox Scheduling

## Goal

Deliver full first-class transactional message scheduling and 3-stage cancellation across `ServiceBroker.Net.Client.Extensibility`, `ServiceBroker.Net.Outbox.Abstractions`, and `ServiceBroker.Net.EntityFrameworkCore` — with zero `NotSupportedException` workarounds and zero silent loss of scheduled delays.

---

## Part A — `ServiceBroker.Net.Client/Extensibility` & Runtime Wiring

1. **`src/ServiceBroker.Net.Client/Extensibility/PreparedOutgoingEnvelope.cs` (edit):**
   - Add trailing optional parameters:
     - `Guid? ScheduleTokenId = null`
     - `DateTimeOffset? ScheduledEnqueueTimeUtc = null`
2. **`src/ServiceBroker.Net.Client/Extensibility/IBrokerOutgoingSink.cs` (edit):**
   - Add `bool TryRemoveScheduled(Guid tokenId);` with XML docs explaining same-attempt removal of an uncommitted scheduled envelope (returns `true` if removed, `false` otherwise).
3. **`src/ServiceBroker.Net.Client/Extensibility/IBrokerEnvelopePreparer.cs` (edit):**
   - Add:
     - `Task<ScheduledMessageHandle> PrepareScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure, IServiceProvider? activeScopeProvider, IBrokerOutgoingSink sink, CancellationToken cancellationToken = default) where TMessage : class;`
     - `Task<ScheduledMessageHandle> PrepareSchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure, IServiceProvider? activeScopeProvider, IBrokerOutgoingSink sink, CancellationToken cancellationToken = default) where TMessage : class;`
4. **`src/ServiceBroker.Net.Client/Extensibility/IRawBrokerTransportDispatcher.cs` (edit):**
   - Add `Task ScheduleRawAsync(PreparedOutgoingEnvelope message, CancellationToken cancellationToken = default);`
5. **`src/ServiceBroker.Net.Client/Runtime/BrokerEnvelopePreparer.cs` (edit):**
   - Inject `TimeProvider` (defaulting to `TimeProvider.System` if not explicitly passed in tests; wired from DI).
   - In `PrepareSendAsync` and `PreparePublishAsync`: after `configure?.Invoke(ctx)`, classify `ctx.ScheduledEnqueueTime` via `ScheduleDelayPolicy`. When future, attach a newly generated UUIDv7 `ScheduleTokenId` and normalized `ScheduledEnqueueTimeUtc` onto `PreparedOutgoingEnvelope`.
   - Implement `PrepareScheduleSendAsync` and `PrepareSchedulePublishAsync`: validate via `ScheduleDelayPolicy`, generate UUIDv7 `tokenId`, set `ctx.ScheduledEnqueueTime = scheduledUtc` when future, run `_pipeline.ExecuteSingleWithResultAsync(...)` (throwing `InvalidOperationException` if a filter short-circuits), capture into `sink`, and return `new ScheduledMessageHandle(tokenId, prepared.Envelope.MessageId, isFuture ? scheduledUtc : nowUtc)`.
6. **`src/ServiceBroker.Net.Client/Runtime/RawBrokerTransportDispatcher.cs` (edit):**
   - Implement `ScheduleRawAsync(PreparedOutgoingEnvelope message, CancellationToken ct)`:
     - Validate `message`, `message.ScheduleTokenId`, and `message.ScheduledEnqueueTimeUtc`.
     - Open OpenTelemetry producer activity with `ServiceBrokerDiagnostics.Operations.Schedule`, `ActivityLink` from `message.TraceParent`/`TraceState`, and `ServiceBrokerDiagnostics.Tags.ServiceBrokerScheduleTokenId`.
     - Call `_transport.ScheduleMessageAsync(new ScheduledTransportMessage(...), ct)`.
     - Record `ServiceBrokerMetrics.RecordMessageScheduled(destinationOrMessageType, ServiceBrokerDiagnostics.Components.Client)`.
7. **`ClientConsumeContextOfT.cs` & `BufferedSendEndpoint.cs` (edit):**
   - When `_accessor?.CurrentSink is { } sink` is active (i.e. inside `UseEntityFrameworkInbox<TDbContext>()`):
     - Scheduled sends/publishes (from `ScheduleSendAsync`/`SchedulePublishAsync` or future `SendContext.ScheduledEnqueueTime`) capture directly into `sink` with `ScheduleTokenId` & `ScheduledEnqueueTimeUtc` so they commit atomically in the same EF Core transaction as `InboxState` and domain state.
     - In `CancelScheduledAsync(Guid tokenId, CancellationToken ct)`, check `sink.TryRemoveScheduled(tokenId)` before `_outgoingBuffer.TryRemoveScheduled(tokenId)` and falling through to `_dispatcher.CancelScheduledAsync(tokenId, ct)`.

---

## Part B — `ServiceBroker.Net.Outbox.Abstractions`

1. **`OutboxMessageRecord.cs` (edit):**
   - Add trailing optional parameters:
     - `Guid? ScheduleTokenId = null`
     - `DateTimeOffset? ScheduledEnqueueTimeUtc = null`
2. **`IOutboxMessageBuffer.cs` (edit):**
   - Add `bool TryRemoveScheduled(Guid tokenId);` with XML doc explaining removal of an uncommitted scheduled `OutboxMessage` from the active unit of work.
3. **`IOutboxStore.cs` (edit):**
   - Add `Task<bool> TryCancelScheduledAsync(Guid tokenId, DateTimeOffset cancelledAtUtc, CancellationToken cancellationToken = default);` with XML doc explaining atomic cancellation of a committed, pending, unlocked scheduled outbox row.

---

## Part C — `ServiceBroker.Net.EntityFrameworkCore`

1. **`Entities/OutboxMessage.cs` (edit):**
   - Add `public Guid? ScheduleTokenId { get; set; }`
   - Add `public DateTime? ScheduledEnqueueTimeUtc { get; set; }`
2. **`Configuration/OutboxMessageEntityTypeConfiguration.cs` (edit):**
   - Add index:
     ```csharp
     builder.HasIndex(m => m.ScheduleTokenId)
         .HasDatabaseName("IX_OutboxMessages_ScheduleTokenId");
     ```
3. **`Locking/EfCoreRelationalMetadataHelper.cs` (edit):**
   - Append `nameof(OutboxMessage.ScheduleTokenId)` (ordinal `20`) and `nameof(OutboxMessage.ScheduledEnqueueTimeUtc)` (ordinal `21`) to `OrderedOutboxPropertyNames`.
   - Read both nullable columns in `ReadOutboxMessage(...)` (normalizing `ScheduledEnqueueTimeUtc` via `NormalizeUtc`).
   - (Automatically picked up by `SqlServerOutboxLockStrategy` and `PostgresOutboxLockStrategy` while preserving ordinals `0`–`19`.)
4. **`Stores/OutboxEntityMapper.cs` (edit):**
   - Map `ScheduleTokenId` and `ScheduledEnqueueTimeUtc` in both `ToEntity` and `ToRecord`.
5. **`Stores/EfCoreOutboxStore.cs` (edit):**
   - Implement `TryCancelScheduledAsync(Guid tokenId, DateTimeOffset cancelledAtUtc, CancellationToken ct)`:
     - Return `false` for `Guid.Empty`.
     - Execute inside `_dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`:
       ```csharp
       int affected = await _dbContext.Set<OutboxMessage>()
           .Where(m =>
               m.ScheduleTokenId == tokenId
               && m.DeliveredAtUtc == null
               && (m.LockId == null || m.LockedUntilUtc <= nowUtc))
           .ExecuteUpdateAsync(
               setters => setters
                   .SetProperty(m => m.DeliveredAtUtc, nowUtc)
                   .SetProperty(m => m.LockId, (Guid?)null)
                   .SetProperty(m => m.LockedUntilUtc, (DateTime?)null),
               ct).ConfigureAwait(false);
       return affected > 0;
       ```
6. **`Runtime/EfCoreOutboxMessageBuffer.cs` (edit):**
   - Implement `TryRemoveScheduled(Guid tokenId)`:
     - Return `false` for `Guid.Empty`.
     - Inspect `_dbContext.ChangeTracker.Entries<OutboxMessage>()` for `EntityState.Added` entries matching `entry.Entity.ScheduleTokenId == tokenId`; detach matching entry and return `true`; otherwise return `false`.
7. **`Runtime/EfCoreBrokerOutgoingSink.cs` (edit):**
   - Forward `envelope.ScheduleTokenId` and `envelope.ScheduledEnqueueTimeUtc?.ToUniversalTime()` onto `OutboxMessageRecord`.
   - Implement `TryRemoveScheduled(Guid tokenId)` delegating to `_buffer.TryRemoveScheduled(tokenId)`.
8. **`Runtime/OutboxDeliveryBatcher.cs` (edit):**
   - Isolate rows where `ScheduledEnqueueTimeUtc is not null` into single-item chunks so immediate rows continue batching contiguously while scheduled rows dispatch individually via `ScheduleRawAsync`.
9. **`Runtime/OutboxDeliveryService.cs` (edit):**
   - When `chunk[0].ScheduledEnqueueTimeUtc is not null`, dispatch via `await _dispatcher.ScheduleRawAsync(envelopes[0], cancellationToken).ConfigureAwait(false);` instead of `SendRawBatchAsync` / `PublishRawBatchAsync`.
10. **`Runtime/OutboxMessageScheduler.cs` (new internal sealed class `OutboxMessageScheduler<TDbContext> : IMessageScheduler`):**
    - Injected with `IServiceProvider scopedProvider`, `IBrokerConsumeOutgoingScope outgoingScope`, `IBrokerEnvelopePreparer envelopePreparer`, `EfCoreOutboxMessageBuffer<TDbContext> buffer`, `IOutboxStore outboxStore`, `IBus bus`, `TimeProvider timeProvider`.
    - `ScheduleSendAsync` & `SchedulePublishAsync` (`DateTimeOffset` and `TimeSpan` overloads):
      - If `_outgoingScope.CurrentConsumeContext is { } active` -> delegate directly to `active`.
      - Otherwise -> delegate to `_envelopePreparer.PrepareScheduleSendAsync` / `PrepareSchedulePublishAsync` with `new EfCoreBrokerOutgoingSink<TDbContext>(_buffer, outboxId: _buffer.OutboxId)`.
    - `CancelScheduledAsync(Guid tokenId, CancellationToken ct)` (3-stage cancellation):
      1. If `tokenId == Guid.Empty` -> return `false`.
      2. Unsaved in `DbContext.ChangeTracker`: if `_buffer.TryRemoveScheduled(tokenId)` -> return `true`.
      3. Committed & pending/unlocked in `OutboxMessages`: if `await _outboxStore.TryCancelScheduledAsync(tokenId, _timeProvider.GetUtcNow(), ct)` -> return `true`.
      4. Already delivered to broker: return `await _bus.CancelScheduledAsync(tokenId, ct)`.
11. **`EntityFrameworkOutboxConfiguratorExtensions.cs` (edit):**
    - Inside `if (options.UseBusOutbox)` `ConfigurePostRegistration`:
      - Remove and re-register `IMessageScheduler` with `OutboxMessageScheduler<TDbContext>` (`Scoped`) alongside `IPublishEndpoint` and `ISendEndpointProvider`.

---

## Part D — Wave 4 Unit Tests

1. Update existing test doubles:
   - `src/ServiceBroker.Net.Tests/Unit/ClientExtensibilitySeamTests.cs` (`RecordingSink.TryRemoveScheduled`)
   - `src/ServiceBroker.Net.Tests/Unit/Outbox/RecordingRawTransportDispatcher.cs` (`ScheduleRawAsync`)
2. Add `src/ServiceBroker.Net.Tests/Unit/Outbox/OutboxMessageSchedulerTests.cs`:
   - `UseBusOutbox()` `ScheduleSendAsync`, `SchedulePublishAsync`, and future `SendContext.ScheduledEnqueueTime` stage `OutboxMessage` rows with `ScheduleTokenId` and `ScheduledEnqueueTimeUtc`, rolled back if `SaveChangesAsync()` is not called.
   - 3-stage `CancelScheduledAsync`:
     - Unsaved entity detached from change tracker -> returns `true`, never written to DB.
     - Committed pending/unlocked row marked cancelled via `TryCancelScheduledAsync` -> returns `true`, never dispatched by `OutboxDeliveryService`.
     - Already delivered row delegates to `IBus.CancelScheduledAsync` and returns broker result.
   - `OutboxDeliveryBatcher` isolates scheduled rows into single-item chunks while keeping adjacent immediate rows batched together.
   - `OutboxDeliveryService` invokes `ScheduleRawAsync` for scheduled rows and `SendRawBatchAsync`/`PublishRawBatchAsync` for immediate rows.
   - `UseEntityFrameworkInbox<TDbContext>()` captures `ConsumeContext.ScheduleSendAsync`/`SchedulePublishAsync` and future `SendContext.ScheduledEnqueueTime` into `EfCoreBrokerOutgoingSink` in the same EF Core transaction as `InboxState`, and supports same-attempt `CancelScheduledAsync(tokenId)`.

---

## Wave 4 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --filter TestCategory=Unit`.
