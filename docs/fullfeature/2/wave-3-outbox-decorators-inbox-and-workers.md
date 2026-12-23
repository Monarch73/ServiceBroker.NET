# Wave 3 — Outbox Decorators, Consumer Inbox Filter, Delivery & Cleanup Workers, and Fluent Registration

## Goal

Implement the runtime Bus Outbox decorators, `InboxConsumeFilter<TDbContext>`, contiguous-run `OutboxDeliveryBatcher`, background `OutboxDeliveryService<TDbContext>` and `InboxCleanupService<TDbContext>`, and the root fluent registration extensions.

---

## Source Files to Create (`src/ServiceBroker.Net.EntityFrameworkCore/`, 1 top-level type per file)

### `Runtime/` (`ServiceBroker.Net.EntityFrameworkCore.Runtime`)
- `OutboxDeliverySignal.cs` (`OutboxDeliverySignal<TDbContext>`):
  - Singleton lightweight async wakeup signal supporting `Notify()` and `Task WaitAsync(TimeSpan delay, TimeProvider timeProvider, CancellationToken cancellationToken)`.
  - Uses `TimeProvider.CreateTimer(...)` + `TaskCompletionSource` (zero polling loops) so virtual `TimeProvider` tests control wakeups deterministically.
- `BusOutboxRegistrationMarker.cs`:
  - Internal singleton marker tracking which `TDbContext` registered `UseBusOutbox()`, failing fast with `ServiceBrokerConfigurationException` if two different `DbContext` types both call `UseBusOutbox()`.
- `EfCoreOutboxMessageBuffer.cs` (`EfCoreOutboxMessageBuffer<TDbContext> : IOutboxMessageBuffer`):
  - Scoped; generates one UUIDv7 `OutboxId` per scope.
  - `EnqueueAsync`: maps `OutboxMessageRecord` to `OutboxMessage` (ensuring `CreatedAtUtc` is UTC), calls `dbContext.Set<OutboxMessage>().Add(entity)` **without** calling `SaveChangesAsync()` (unit-of-work commits atomically with domain entities), increments `ServiceBrokerOutboxMetrics.RecordOutboxEnqueued(...)`.
- `EfCoreBrokerOutgoingSink.cs` (`EfCoreBrokerOutgoingSink<TDbContext> : IBrokerOutgoingSink`):
  - Maps `PreparedOutgoingEnvelope` to `OutboxMessageRecord` with either `outboxId` (Bus Outbox) or `(inboxMessageId, inboxEndpointName)` (Consumer Inbox).
  - Enqueues via `IOutboxMessageBuffer` (`EfCoreOutboxMessageBuffer<TDbContext>`) and increments `CapturedCount`.
- `OutboxPublishEndpoint.cs` (`OutboxPublishEndpoint<TDbContext> : IPublishEndpoint`):
  - If `outgoingScope.CurrentConsumeContext is { } active`, delegates directly to `active` (preserving `InboxConsumeFilter` sink redirection or non-inbox broker-atomic buffering).
  - Otherwise prepares via `IBrokerEnvelopePreparer.PreparePublishAsync` / `PreparePublishBatchAsync` with a scoped `EfCoreBrokerOutgoingSink<TDbContext>` carrying the scope's `OutboxId`.
- `OutboxSendEndpointProvider.cs` (`OutboxSendEndpointProvider<TDbContext> : ISendEndpointProvider`):
  - If `outgoingScope.CurrentConsumeContext is { } active`, delegates directly to `active.GetSendEndpointAsync(endpointName, ct)`.
  - Otherwise returns `new OutboxSendEndpoint<TDbContext>(endpointName, ...)`.
- `OutboxSendEndpoint.cs` (`OutboxSendEndpoint<TDbContext> : ISendEndpoint`):
  - Calls `IBrokerEnvelopePreparer.PrepareSendAsync` / `PrepareSendBatchAsync` with the scoped `EfCoreBrokerOutgoingSink<TDbContext>`.
- `InboxConsumeFilter.cs` (`InboxConsumeFilter<TDbContext> : IConsumeFilter`):
  - Resolves `endpointName = outgoingScope.CurrentEndpointName ?? context.BrokerInfo.ServiceName ?? context.DestinationService`.
  - Executes inside `dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`:
    1. On retrying attempts, calls `dbContext.ChangeTracker.Clear()`.
    2. Checks `ownsTransaction = dbContext.Database.CurrentTransaction is null`; if `true`, begins transaction with `options.IsolationLevel`.
    3. Fast-path lookup on `InboxStates` by `(context.MessageId, endpointName)`:
       - If found and `ProcessedAtUtc != null`: disposes read-only owned tx, calls `ServiceBrokerOutboxMetrics.RecordInboxDuplicateSkipped(endpointName)`, returns (ACK).
       - If found and `ProcessedAtUtc == null`: throws `OutboxConcurrencyException`.
    4. Inserts `InboxState` (`ReceivedAtUtc = nowUtc`, `ProcessedAtUtc = null`, `LockId = lockId`, `ConcurrencyToken = Guid.CreateVersion7()`) and flushes via `dbContext.SaveChangesAsync(ct)` to acquire the exclusive unique-index lock inside the open transaction.
    5. On `DbUpdateException` where `EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(ex)`:
       - Rolls back owned tx, clears `ChangeTracker`, re-queries `InboxState`:
         - If `ProcessedAtUtc != null`: records duplicate skipped, returns (ACK).
         - If row is gone (racing winner rolled back): retry claim once before throwing `OutboxConcurrencyException`.
         - If `ProcessedAtUtc == null`: throws `OutboxConcurrencyException`.
    6. Pushes `EfCoreBrokerOutgoingSink<TDbContext>(inboxMessageId: context.MessageId, inboxEndpointName: endpointName)` onto `outgoingScope` (`using IDisposable _ = ...`).
    7. Invokes `await next(context, ct)` (consumer may call `SaveChangesAsync()` mid-handler or leave it to the filter; all writes stay inside the open transaction).
    8. Sets `inboxState.ProcessedAtUtc = nowUtc`, `inboxState.LockId = null`, `inboxState.ConcurrencyToken = Guid.CreateVersion7()`, calls `await dbContext.SaveChangesAsync(ct)`, commits owned transaction.
    9. Records `ServiceBrokerOutboxMetrics.RecordInboxProcessed(endpointName)`; if `sink.CapturedCount > 0`, calls `signal.Notify()`.
    10. On any exception (including `OperationCanceledException`): rolls back owned transaction (if not already completed), clears `ChangeTracker`, and rethrows.
- `OutboxDeliveryBatcher.cs`:
  - Pure static helper partitioning `IReadOnlyList<OutboxMessageRecord>` (sorted by `SequenceNumber ASC`) into contiguous runs of matching `OperationKind` (`Send` vs `Publish`), splitting whenever adding the next envelope would exceed `maxBatchPayloadBytes` (always allowing at least 1 item per chunk).
- `OutboxDeliveryService.cs` (`OutboxDeliveryService<TDbContext> : IServiceBrokerHostedService, IOutboxDeliveryService, IDisposable`):
  - Singleton; creates a fresh `AsyncServiceScope` per cycle (zero captive `DbContext`).
  - `Interlocked` idempotent `StartAsync` / `StopAsync`.
  - On `StartAsync`, performs in-memory `EfCoreRelationalMetadataHelper.EnsureModelConfigured<TDbContext>(dbContext)` check inside a scope without opening a DB connection (preserves `FR-024`).
  - Background loop waits via `OutboxDeliverySignal<TDbContext>.WaitAsync(options.QueryDelay, timeProvider, ct)` and calls `DeliverNextBatchAsync(ct)`.
  - `DeliverNextBatchAsync(ct)`:
    - Generates `lockId = Guid.CreateVersion7()`, claims up to `options.QueryMessageLimit` rows.
    - Iterates chunks from `OutboxDeliveryBatcher.BuildChunks(...)`:
      - Calls `IRawBrokerTransportDispatcher.SendRawBatchAsync` or `PublishRawBatchAsync`.
      - On success: calls `outboxStore.MarkDeliveredAsync(lockId, chunkIds, timeProvider.GetUtcNow(), ct)` immediately and records `ServiceBrokerOutboxMetrics.RecordOutboxDelivered(...)`.
      - On non-cancellation exception: scrubs `ex.Message` via `SensitiveDataRedactor.ScrubSecrets` (truncated to `2048` chars), computes exponential backoff with bounded jitter (`min(MaxDelay, BaseDelay * 2^(min(attempt - 1, 10))) * jitter[0.85..1.15]`, capped at `MaxDelay`), calls `outboxStore.RecordDeliveryFailureAsync(...)` for the failed chunk, records `ServiceBrokerOutboxMetrics.RecordOutboxDeliveryFailure(...)`, calls `outboxStore.ReleaseLockAsync(...)` for all unattempted remaining rows (without incrementing `AttemptCount`), logs via `[LoggerMessage]`, and returns.
      - On `OperationCanceledException` during shutdown: releases locks on all undelivered claimed rows using a bounded 2-second cleanup CTS (`CancellationToken.None` linked with timeout).
- `InboxCleanupService.cs` (`InboxCleanupService<TDbContext> : IServiceBrokerHostedService, IDisposable`):
  - Singleton; `Interlocked` idempotent `StartAsync` / `StopAsync`.
  - Uses `PeriodicTimer(options.InboxCleanupInterval, timeProvider)`.
  - Each sweep creates a fresh `AsyncServiceScope`, purges expired `InboxStates` (`nowUtc - DuplicateDetectionWindow`) in bounded batches (`CleanupBatchSize`), and—if `OutboxRetentionWindow is { } retention`—purges delivered `OutboxMessages` (`nowUtc - retention`) in bounded batches. Records `ServiceBrokerOutboxMetrics.RecordInboxPurged` / `RecordOutboxPurged`.

### Root Extensions (`ServiceBroker.Net.EntityFrameworkCore`)
- `EntityFrameworkOutboxConfiguratorExtensions.cs`:
  - `AddEntityFrameworkOutbox<TDbContext>(this IServiceBrokerClientConfigurator configurator, Action<IEntityFrameworkOutboxConfigurator>? configure = null) where TDbContext : DbContext`:
    - Casts `configurator` to `IServiceBrokerClientServiceConfigurator` (throws `ServiceBrokerConfigurationException` if unsupported).
    - Validates options eagerly; rejects duplicate registration for the same `TDbContext`.
    - Registers `EfCoreOutboxOptions<TDbContext>`, lock strategy holder (singleton), `OutboxDeliverySignal<TDbContext>` (singleton), `EfCoreOutboxMessageBuffer<TDbContext>` (scoped + `TryAddScoped<IOutboxMessageBuffer>`), `EfCoreOutboxStore<TDbContext>` (scoped + `TryAddScoped<IOutboxStore>`), `EfCoreInboxStore<TDbContext>` (scoped + `TryAddScoped<IInboxStore>`), `InboxConsumeFilter<TDbContext>` (scoped).
    - Registers `OutboxDeliveryService<TDbContext>` **once** as a concrete singleton, forwards `IOutboxDeliveryService` to that singleton, and registers `IHostedService` forwarding to that same singleton **only if** `!options.DisableDeliveryService`.
    - Registers `InboxCleanupService<TDbContext>` as singleton and forwards `IHostedService` **only if** `!options.DisableInboxCleanupService`.
    - If `options.UseBusOutbox` is enabled: registers `BusOutboxRegistrationMarker` check and calls `serviceConfigurator.ConfigurePostRegistration(...)` to replace scoped `IPublishEndpoint` with `OutboxPublishEndpoint<TDbContext>` and scoped `ISendEndpointProvider` with `OutboxSendEndpointProvider<TDbContext>` (leaving singleton `IBus` untouched).
  - `UseEntityFrameworkInbox<TDbContext>(this IServiceBrokerClientConfigurator configurator) where TDbContext : DbContext`:
    - Registers `InboxConsumeFilter<TDbContext>` as a global consume filter.
- `EntityFrameworkInboxEndpointExtensions.cs`:
  - `UseEntityFrameworkInbox<TDbContext>(this IReceiveEndpointConfigurator configurator) where TDbContext : DbContext`:
    - Calls `configurator.AddConsumeFilter<InboxConsumeFilter<TDbContext>>()`.

---

## Wave 3 Gate

Run sequentially:
1. `dotnet --version` (confirm `10.x`)
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --filter TestCategory=Unit`
