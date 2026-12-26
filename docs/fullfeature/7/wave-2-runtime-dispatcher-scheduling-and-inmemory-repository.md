# Wave 2 — Runtime Dispatcher, Scheduling & `InMemorySagaRepository<TState>`

## Goal

Implement the saga persistence abstractions, thread-safe snapshot-rollback `InMemorySagaRepository<TState>`, runtime dispatcher (lifecycle ordering, `CompositeEvent`, `Catch<TException>`, Feature #03 scheduling + stale-token guard, OpenTelemetry spans/metrics/logs, post-commit observer notifications), client registration extensions (`AddSagaStateMachine`, `ConfigureSaga`, `ConfigureEndpoints` single-queue grouping), and comprehensive unit tests.

---

## 1. New Files in `src/ServiceBroker.Net.Sagas/`

### `Persistence/` (9) — namespace `ServiceBroker.Net.Sagas.Persistence` (edges: `[Exceptions, Diagnostics, Configuration]`)
1. `ISagaRepository.cs` — `SendAsync<TMessage>(SagaCorrelationPlan<TState, TMessage> plan, ConsumeContext<TMessage> context, Func<SagaInstanceContext<TState, TMessage>, CancellationToken, Task<SagaExecutionResult>> behavior, CancellationToken cancellationToken)`.
2. `ISagaQueryRepository.cs` — read-only live query interface used by `ITestHarness` (`FindByIdAsync`, `QueryAsync`).
3. `ISagaObserver.cs` — notified after committed create, transition, update, or finalize.
4. `SagaCorrelationPlan.cs` — carries correlation mode (`ById` vs `ByExpression`), `Expression<Func<TState, bool>>`, compiled getter, `InsertOnInitial`, factory delegate, and missing-instance metadata.
5. `SagaInstanceContext.cs` — carries `TState Instance`, `bool IsNew`, and `IServiceProvider ScopedServices`.
6. `SagaExecutionResult.cs` — outcome flags (`ShouldPersist`, `ShouldDelete`, `WasCreated`, `FromState`, `ToState`, `IsFinalized`, `WasIgnored`).
7. `InMemorySagaRepositoryOptions.cs` — `bool CloneOnRead { get; set; } = true;`.
8. `InMemorySagaStore.cs` — singleton thread-safe dictionary of saga entries with reference-counted per-`CorrelationId` `SemaphoreSlim` (full parallelism across distinct `CorrelationId`s, strict serialization within the same `CorrelationId`).
9. `InMemorySagaRepository.cs` — scoped wrapper over `InMemorySagaStore<TState>` implementing both `ISagaRepository<TState>` and `ISagaQueryRepository<TState>`. Captures a JSON snapshot before invoking the behavior and restores it on exception so failed transitions leave zero partial mutations in memory; clears `IBrokerConsumeOutgoingScope` on failure.

### `Runtime/` (5) — namespace `ServiceBroker.Net.Sagas.Runtime` (edges: `[Exceptions, Diagnostics, Activities, Configuration, Persistence]`)
1. `SagaMessageDispatcher.cs`
   - Lifecycle execution order on actual state changes: `WhenLeave` -> `WhenLeaveAny` -> state property update -> `WhenEnter` -> `WhenEnterAny` -> `Finally` (skipping leave/enter on self-transitions; treating `Finalize` as transitioning to `Final`).
   - Loop guard: `MaxTransitionDepth = 32` (throws `SagaException` if chained transitions exceed limit).
   - `CompositeEvent` bitmask transition: sets constituent bit and fires the composite event exactly once on the incomplete-to-complete transition (duplicates do not double-fire).
   - `Catch<TException>`: never swallows `OutOfMemoryException`, `OperationCanceledException` when the caller's token is cancelled, or `SagaConcurrencyException`.
   - `SetCompletedWhenFinalized()` / custom `SetCompleted(predicate)`: marks `ShouldDelete = true` (including single-event initial-to-final transitions without writing an orphaned row).
   - Scheduling & stale-timeout guard:
     - `.Schedule(timeout, ...)`: best-effort cancels any existing non-null token on `ctx.Saga`, pre-allocates UUIDv7 `SendContext.ScheduleTokenId`, stamps `"x-sb-saga-schedule-token"`, sets `CorrelationId = ctx.Saga.CorrelationId` and `PartitionKey = ctx.Saga.CorrelationId.ToString("D")` (when `UsePartitionKey == true`), defaults to `ScheduleSendAsync(currentEndpointName, ...)` (or `DestinationEndpoint`, or `SchedulePublishAsync` when `UsePublish == true`), and stores `handle.TokenId`.
     - `.Unschedule(timeout)`: clears the token property and calls scoped `IMessageScheduler.CancelScheduledAsync` (or `ConsumeContext.CancelScheduledAsync` fallback).
     - On `timeout.Received`: verifies `"x-sb-saga-schedule-token"` against the saga's current token property; discards mismatches cleanly (`EventId 9006`, `servicebroker.sagas.stale_schedules_ignored`). Clears token property before executing activities on match. Messages without the header still execute normally.
   - Missing-instance policies (`Fault` default throwing `SagaNotFoundException`, `Discard`, `Execute`, `ExecuteAsync`; schedule events default to `Discard`).
   - Unhandled-event policy (`Ignore(event)` per state or machine-level `OnUnhandledEvent`, default `Throw` throwing `SagaUnhandledEventException`).
   - Emits `ServiceBrokerSagaDiagnostics` child spans, `ServiceBrokerSagaMetrics`, `[LoggerMessage]` events `9001`–`9010`, and invokes `ISagaObserver<TState>` strictly **after** successful persistence commit.
2. `SagaEventConsumer.cs` — `internal sealed class SagaEventConsumer<TStateMachine, TState, TMessage> : IConsumer<TMessage>` (open generic type definition so `AddConsumers(Assembly)` ignores it automatically).
3. `SagaEventConsumerDefinition.cs` — assigns the single shared saga endpoint name to all event adapters of a saga and invokes `SagaDefinition<TState>.ConfigureSaga(ep)` once per endpoint.
4. `SagaEndpointNameFormatter.cs` — strips `"StateMachine"` suffix and formats as kebab-case (e.g., `OrderStateMachine` -> `"order"`) unless overridden by `SagaDefinition<TState>.EndpointName`.
5. `SagaRegistrationConfigurator.cs` — implements `ISagaRegistrationConfigurator<TState>`, tracks repository registration, and fails fast in `ConfigurePostRegistration` with `ServiceBrokerConfigurationException` if no repository was configured.

### Root Extensions (2) — namespace `ServiceBroker.Net.Sagas`
1. `ServiceBrokerSagaConfiguratorExtensions.cs` — `AddSagaStateMachine<TStateMachine, TState>`, `AddSagaStateMachine<TStateMachine, TState, TDefinition>`, `InMemoryRepository<TState>`.
2. `ServiceBrokerSagaEndpointExtensions.cs` — `ConfigureSaga<TStateMachine, TState>` on `IReceiveEndpointConfigurator`.

---

## 2. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/Sagas/SagaRuntimeAndInMemoryTests.cs`** covering:
- Initial creation, multi-step transitions, self-transitions, `WhenLeave`/`WhenLeaveAny`/`WhenEnter`/`WhenEnterAny`/`Finally` exact ordering, and `MaxTransitionDepth = 32` guard.
- `SetCompletedWhenFinalized()` deletion (including initial-to-final single-event transition) vs retaining `Final` state when disabled.
- `CompositeEvent` out-of-order fork-join and duplicate delivery idempotency.
- `If`, `IfElse`, `IfAsync`, `IfElseAsync`, `Switch`, DI-resolved `Activity<TActivity>()`, `Catch<TException>` (verifying `OperationCanceledException` and `SagaConcurrencyException` are never swallowed).
- Inbound `Respond`/`RespondAsync` (including inside `OnMissingInstance(m => m.ExecuteAsync(...))`).
- Missing-instance policies (`Fault`, `Discard`, `Execute`, `ExecuteAsync`) and unhandled-event policies (`Throw`, `Ignore`, per-state `Ignore`).
- `Schedule` (default `ScheduleSendAsync` to own endpoint + `UsePublish = true` + `DestinationEndpoint`), reschedule auto-cancellation, `Unschedule`, stale-token header mismatch discard, and headerless manual timeout acceptance.
- `InMemorySagaRepository`: concurrent same-`CorrelationId` serialization, concurrent distinct-`CorrelationId` parallelism, snapshot rollback on exception, and `ClearBufferedOutgoing()`.
- `AddSagaStateMachine` + `ConfigureEndpoints()` creates one shared endpoint; `ConfigureSaga` creates no duplicate; `AddConsumers(assembly)` ignores `SagaEventConsumer<,,>`; missing repository throws `ServiceBrokerConfigurationException`; `SagaDefinition<TState>` precedence (`Global < SagaDefinition < Explicit ReceiveEndpoint`).

---

## 3. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet pack src/ServiceBroker.Net.Sagas/ServiceBroker.Net.Sagas.csproj --no-build -p:SagasMinVerVersionOverride=1.0.0-preview.1 -o artifacts/pack-wave2` (delete immediately after verification).
5. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
