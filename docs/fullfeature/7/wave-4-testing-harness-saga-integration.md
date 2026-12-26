# Wave 4 — `ITestHarness` Saga Integration & Virtual-Time Tests

## Goal

Integrate event-driven (zero-polling-sleep) saga observation and query probes into `ServiceBroker.Net.Testing` so teams can test state-machine sagas deterministically under `ManualTimeProvider` with both `InMemorySagaRepository<TState>` and SQLite `EntityFrameworkSagaRepository<TState, TDbContext>` — completely zero-Docker.

---

## 1. Modified Files in `src/ServiceBroker.Net.Testing/` (4)

1. **`src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`**
   - Add `<ProjectReference Include="..\ServiceBroker.Net.Sagas\ServiceBroker.Net.Sagas.csproj" />`.
   - Zero EF Core, SQL, DB driver, `Service`, or `TestBench` dependencies.
2. **`src/ServiceBroker.Net.Testing/ITestHarness.cs`**
   - Add `ISagaStateMachineTestHarness<TStateMachine, TState> GetSagaStateMachineHarness<TStateMachine, TState>() where TStateMachine : ServiceBrokerStateMachine<TState> where TState : class, ISagaState;`.
3. **`src/ServiceBroker.Net.Testing/Runtime/ServiceBrokerTestHarness.cs`**
   - Implement `GetSagaStateMachineHarness<TStateMachine, TState>()` using singleton `SagaHarnessRegistry`, `IServiceScopeFactory` (for live `ISagaQueryRepository<TState>` queries), and the harness's `Consumed`/`Faulted` probe lists filtered to `SagaEventConsumer<TStateMachine, TState, *>`.
4. **`src/ServiceBroker.Net.Testing/ServiceBrokerTestHarnessServiceCollectionExtensions.cs`**
   - Register singleton `SagaHarnessRegistry` and open-generic singleton `ISagaObserver<>` -> `HarnessSagaObserver<>`.

---

## 2. New Files in `src/ServiceBroker.Net.Testing/` (6)

### Root (2) — namespace `ServiceBroker.Net.Testing`
1. `ISagaProbeList.cs` — `Count`, `Snapshot()`, `Contains(Guid)`, `AnyAsync(Guid, CancellationToken)`, `AnyAsync(Func<TState, bool>?, CancellationToken)`, `SelectAsync(Func<TState, bool>?, CancellationToken)`.
2. `ISagaStateMachineTestHarness.cs` — `StateMachine`, `Created`, `Sagas`, `Consumed`, `Faulted`, `ExistsAsync`, `NotExistsAsync`, `Contains`, `ContainsInState`, `ContainsInStateAsync`.

### `Observation/` (2) — namespace `ServiceBroker.Net.Testing.Observation`
1. `SagaProbeList.cs` — event-driven probe list using `TaskCompletionSource` wakeups with wall-clock `TimeProvider.System` timeout (`TestHarnessOptions.TestTimeout`), never deadlocking when `ManualTimeProvider` is frozen.
2. `SagaStateMachineTestHarness.cs` — implements `ISagaStateMachineTestHarness<TStateMachine, TState>`, supporting both live `ISagaQueryRepository<TState>` queries (works identically with `InMemorySagaRepository` and `EntityFrameworkSagaRepository`) and event-driven state transition assertions.

### `Runtime/` (2) — namespace `ServiceBroker.Net.Testing.Runtime`
1. `SagaHarnessRegistry.cs` — singleton thread-safe registry storing per-`TState` probe streams and wake-up waiters.
2. `HarnessSagaObserver.cs` — open-generic `ISagaObserver<TState>` forwarding committed saga lifecycle notifications into `SagaHarnessRegistry`.

---

## 3. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/Sagas/SagaTestHarnessTests.cs`** covering:
- Full order-fulfillment workflow using `ManualTimeProvider`:
  - `OrderSubmitted` creates saga and schedules `PaymentExpired`.
  - `PaymentReceived` before timeout unschedules, transitions to `Paid`, finalizes, and deletes row.
  - Advancing `ManualTimeProvider` past `Delay` fires `PaymentExpired` and transitions to `Cancelled`.
  - Rescheduling + advancing past old deadline discards the stale token cleanly without mutating state.
- `CompositeEvent` fork-join verified via `ContainsInStateAsync`.
- Inbound `Respond`/`RespondAsync` verified via `harness.CreateRequestClient<T>()`.
- `PublishFaults` emits `Fault<TMessage>` when a saga activity throws terminally.
- Resilience interop (rate limit / kill switch / circuit breaker) on a saga endpoint.
- Identical assertions passing against **both** `InMemorySagaRepository<TState>` and SQLite `EntityFrameworkSagaRepository<TState, TDbContext>` + Outbox/Inbox.
- Frozen `ManualTimeProvider` timeout behavior verifying `ExistsAsync`/`ContainsInStateAsync` never deadlock.

---

## 4. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet restore`
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
5. `dotnet pack src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj --no-build -p:TestingMinVerVersionOverride=1.0.0-preview.1 -o artifacts/pack-wave4` (delete immediately after verification).
6. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
