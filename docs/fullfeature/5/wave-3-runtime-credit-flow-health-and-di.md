# Wave 3 — Runtime, Credit Flow, Health Check & DI Integration

## Goal

Wire `EndpointResilienceRegistry` into `MessageDispatcher`, `DeliveryExecutionCoordinator`, `ConsumeStreamWorker`, `ServiceBrokerClientHostedService`, `EndpointStreamStateTracker`, `ServiceBrokerClientHealthCheck`, and `ServiceBrokerClientServiceCollectionExtensions` — ensuring exact Layer 0–9 pipeline ordering, `DeliveryLeaseHeartbeater` cooperation, `ActiveGrpcStreams` metric safety, `Paused`/`Degraded` health reporting, and startup warning `EventId 5009`.

---

## Files to Create / Modify

### 1. Runtime (`src/ServiceBroker.Net.Client/Runtime/`)
- **Modify `EndpointStreamState.cs`**: add `Paused = 3`.
- **Modify `IEndpointStreamStateProvider.cs`** & **`EndpointStreamStateTracker.cs`**:
  - Add optional per-endpoint Kill Switch state detail: `SetKillSwitchState(string endpointName, string? state)` / `TryGetKillSwitchState(string endpointName, out string? state)` (cleared on `Clear()` and non-paused transitions).
- **Create `DeliveryDispatchResult.cs`**:
  - Internal record/struct carrying `(DeliverySettlementRequest Settlement, ResilienceOutcome Outcome)` from `MessageDispatcher` to `DeliveryExecutionCoordinator`.
- **Modify `MessageDispatcher.cs`**:
  - Inject optional `EndpointResilienceRegistry?` (preserving clean unit-test construction).
  - Implement Layer 4 (`EndpointRateLimiter.AcquireAsync`) **before** creating `AsyncServiceScope` (zero held app DB / EF Core Inbox transactions while waiting) and **inside** Tier 1 immediate retry loop; skip permit acquisition when `CircuitBreakerGate.IsCurrentlyOpen()` is `true` so fast-failed messages waste zero permits.
  - Implement Layer 7 (`CircuitBreakerGate.ExecuteAsync`) **inside** `ExecuteConsumeFiltersAsync` around consumer invocation so `HarnessConsumeObserverFilter` observes `CircuitBreakerOpenException` in `harness.Faulted` and EF Core Inbox rolls back cleanly.
  - Classify final `ResilienceOutcome` accurately for Kill Switch (`ACK -> Success`; `Expired`/`Unhandled`/`MessageSerializationException`/host-cancellation OCE -> `Ignored`; `DelayedRedelivery`/`DeadLetter`/`RequestFault` -> evaluated against Kill Switch `Handle`/`Ignore`).
- **Modify `DeliveryExecutionCoordinator.cs`**:
  - Inject optional `EndpointResilienceRegistry?`.
  - Keep `DeliveryLeaseHeartbeater` active across the full `MessageDispatcher.DispatchAsync(...)` call (including rate-limit waits and immediate retry delays).
  - Report `DeliveryDispatchResult.Outcome` to `KillSwitchCoordinator.RecordOutcomeAndGetCreditsToGrant(deliveryId, outcome)`.
  - When `creditsToGrant > 0`, await `EndpointRateLimiter.WaitForCapacityAsync(...)` before sending `stream.GrantCreditsAsync(creditsToGrant, ...)`; skip `GrantCreditsAsync` when `creditsToGrant == 0`.
- **Modify `ConsumeStreamWorker.cs`**:
  - Inject optional `EndpointResiliencePipeline?`.
  - Keep `ConsumeStreamInit.InitialCredits = endpoint.ConcurrencyLimit` (critical server `CreditWindow` invariant).
  - Introduce `IsStreamActiveState(EndpointStreamState s) => s is EndpointStreamState.Connected or EndpointStreamState.Paused` in `TransitionState` so `Connected <-> Paused` transitions **never** decrement `servicebroker.grpc.streams.active`.
  - Attach/detach stream probe callback in `PumpStreamEventsAsync`; call `TryClaimProbeDelivery(delivery.DeliveryId)` on incoming deliveries.
  - Update `EndpointStreamState.Paused` <-> `Connected` and `SetKillSwitchState(...)` on Kill Switch state transitions.
  - In `TryReconnectStreamAsync`, await `WaitUntilReconnectAllowedAsync(stopAcceptingToken)` if the stream dropped while Kill Switch is `Open`.
- **Modify `ServiceBrokerClientHostedService.cs`**:
  - Inject `EndpointResilienceRegistry`.
  - Emit `Warning` `EventId 5009` (`RateLimitConcurrencyWarning`) in `StartAsync` when an endpoint has `RateLimitPolicy.IsEnabled` and `ConcurrencyLimit > 1` with estimated worst-case initial burst wait `((ConcurrencyLimit - 1) / permitsPerSecond) > 30s`.
  - Pass each endpoint's `EndpointResiliencePipeline` into its `ConsumeStreamWorker`.

### 2. Health Check (`src/ServiceBroker.Net.Client/Health/`)
- **Modify `ServiceBrokerClientHealthCheck.cs`**:
  - Report `endpoint:{name}` (`"Connected"`, `"Paused"`, `"Reconnecting"`, `"Stopped"`) and `endpoint:{name}:killSwitch` (`"Open"` / `"HalfOpen"` when paused/probing).
  - Health status mapping:
    - All `Connected` -> **`Healthy`**
    - Zero `Connected` AND zero `Paused` -> **`Unhealthy`**
    - Any `Paused` or partial `Connected` -> **`Degraded`** with counts (`{connected}/{total} connected, {paused} paused, {reconnecting} reconnecting, {stopped} stopped`).

### 3. DI Wiring (`src/ServiceBroker.Net.Client/`)
- **Modify `ServiceBrokerClientServiceCollectionExtensions.cs`**:
  - Register `EndpointResilienceRegistry` as `Singleton` resolving `sp.GetService<TimeProvider>() ?? TimeProvider.System`.
  - Wire `EndpointResilienceRegistry` into `MessageDispatcher`, `DeliveryExecutionCoordinator`, and `ServiceBrokerClientHostedService`.

### 4. Unit / In-Memory Harness Integration Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `ResilienceRuntimeIntegrationTests.cs`**:
  - Kill Switch credit suspension via mock `IBrokerConsumeStream` & `ITestHarness` + `ManualTimeProvider`: trips at threshold, zero extra DLQs, `Paused` / `Degraded` health, `ActiveGrpcStreams` stays `1`, single probe on `RestartTimeout`, full backlog drain on recovery.
  - Circuit Breaker + Tier 1 `UseImmediateRetry` fast handoff to Tier 2 `UseDelayedRedelivery` + `harness.Faulted` observation of `CircuitBreakerOpenException`.
  - Rate Limiter pacing + `DeliveryLeaseHeartbeater` extending leases during wait.
  - Graceful `StopAsync` while Kill Switch is `Open` or deliveries are waiting on a rate limit.
  - Per-endpoint state isolation when resilience policies are configured globally.

---

## Wave 3 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Pack `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj` in `Release` (`--no-restore -o artifacts/pack-check`), verify `<EnablePackageValidation>true</EnablePackageValidation>`, then delete `artifacts/pack-check`.
5. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
