# Wave 2 — Pure `TimeProvider`-Native Resilience Engines (`ServiceBroker.Net.Client.Resilience`)

## Goal

Build the zero-dependency, `TimeProvider`-native resilience engines under `ServiceBroker.Net.Client.Resilience` (`EndpointRateLimiter`, `CircuitBreakerGate`, `KillSwitchCoordinator`, `EndpointResiliencePipeline`, `EndpointResilienceRegistry`) with strict lock discipline, straggler isolation, structured `[LoggerMessage]` logging (`5001`–`5009`), bounded-cardinality OTel metrics, and comprehensive deterministic virtual-time unit tests.

---

## Files to Create

### 1. `src/ServiceBroker.Net.Client/Resilience/`
Layer rules: `Resilience -> [Configuration, ServiceBroker.Net.Client]` (zero `Transport`, `Runtime`, `Health`, or `Extensibility` imports). One top-level type per file (`RCS1060`).

- **Create `ClientLogEventIds.cs`** (`5001`–`5009`):
  - `KillSwitchTripped = 5001` (`Warning`)
  - `KillSwitchProbing = 5002` (`Information`)
  - `KillSwitchClosed = 5003` (`Information`)
  - `KillSwitchProbeFailed = 5004` (`Warning`)
  - `CircuitBreakerOpened = 5005` (`Warning`)
  - `CircuitBreakerHalfOpen = 5006` (`Information`)
  - `CircuitBreakerClosed = 5007` (`Information`)
  - `RateLimitWaitThrottled = 5008` (`Debug`)
  - `RateLimitConcurrencyWarning = 5009` (`Warning`)
- **Create `KillSwitchState.cs`** (`internal enum KillSwitchState { Closed = 0, Open = 1, HalfOpen = 2 }`).
- **Create `CircuitBreakerState.cs`** (`internal enum CircuitBreakerState { Closed = 0, Open = 1, HalfOpen = 2 }`).
- **Create `ResilienceOutcome.cs`** (`internal enum ResilienceOutcome { Success = 0, TrackedFailure = 1, Ignored = 2 }`).
- **Create `EndpointRateLimiter.cs`** (`IDisposable`):
  - Zero extra NuGet packages; uses BCL `Lock`, FIFO `Queue<Waiter>`, and `TimeProvider` (`GetTimestamp()`, `GetElapsedTime()`, `CreateTimer()`).
  - Supports `FixedWindow`, `SlidingWindow`, and `TokenBucket`.
  - Methods: `AcquireAsync(CancellationToken)` and `WaitForCapacityAsync(CancellationToken)` (for post-settlement credit pacing).
  - Cancels queued waiters cleanly with zero leaks; records `ServiceBrokerMetrics.RecordRateLimitWait` and logs `EventId 5008` (`Debug`) when waiting occurs.
  - `Dispose()` cancels all pending waiters and disposes the internal timer cleanly.
- **Create `CircuitBreakerGate.cs`**:
  - `TimeProvider`-native `Closed -> Open -> HalfOpen -> Closed` state machine.
  - Non-consuming `IsCurrentlyOpen()` peek (used by `MessageDispatcher` to skip rate-limit permit acquisition when already `Open`).
  - `ExecuteAsync<TState>(TState state, Func<TState, CancellationToken, Task> action, CancellationToken ct)`:
    - `Closed`: invokes action; records `Success` or `TrackedFailure` (via `ExceptionFilterMatcher`) in sliding `TrackingPeriod` window. Trips to `Open` when `total >= ActiveThreshold && (double)failures / total >= TripThreshold`, logs `EventId 5005`, records `open` transition metric.
    - `Open`: before `ResetInterval`, throws `CircuitBreakerOpenException(endpointName, remaining)` and calls `RecordCircuitBreakerRejected`. Once `ResetInterval` elapses, transitions `Open -> HalfOpen` (`EventId 5006`, `half_open` metric) and permits strictly 1 concurrent probe.
    - `HalfOpen`: concurrent callers fast-fail with `CircuitBreakerOpenException`. Probe `Success` -> `Closed` (`EventId 5007`, `closed` metric); `TrackedFailure` -> `Open` (`EventId 5005`, `open` metric); `Ignored` exception -> remains `HalfOpen` and releases the probe slot.
- **Create `KillSwitchCoordinator.cs`** (`IDisposable`):
  - Guards state, sliding window, `_heldCredits`, `_probePendingDispatch`, and `_activeProbeDeliveryId` under a single `Lock` (never held across `await`).
  - `AttachStreamProbeCallback(Func<int, CancellationToken, Task> grantCredits, Action<KillSwitchState> onStateChanged)` / `DetachStream()` (resets per-stream `_heldCredits = 0` on detach).
  - `TryClaimProbeDelivery(string deliveryId)` called when a delivery arrives while `_probePendingDispatch` is `true`.
  - `RecordOutcomeAndGetCreditsToGrant(string deliveryId, ResilienceOutcome outcome)`:
    - `Closed`: returns `1`; if sliding window trips (`total >= ActivationThreshold && (double)failures / total >= TripThreshold`), transitions `Closed -> Open`, clears window, increments `_heldCredits++`, starts `RestartTimeout` timer (`TimeProvider.CreateTimer`), logs `EventId 5001`, records `open` metric, notifies `onStateChanged(Open)`, and returns `0`.
    - `Open`: increments `_heldCredits++`, returns `0`.
    - `HalfOpen`: if `deliveryId != _activeProbeDeliveryId` (straggler), increments `_heldCredits++` and returns `0`. On probe `Success` -> `Closed`, restores `1 + _heldCredits` (resets `_heldCredits = 0`), logs `EventId 5003`, records `closed` metric. On probe `TrackedFailure` -> `Open`, increments `_heldCredits++`, re-arms `RestartTimeout`, logs `EventId 5004`, records `open` metric, returns `0`. On probe `Ignored` -> stays `HalfOpen`, sets `_probePendingDispatch = true`, returns `1`.
  - Timer callback mutates state inside `lock (_gate)`, decrements `_heldCredits--` (if `> 0`), sets `_probePendingDispatch = true`, logs `EventId 5002`, records `half_open` metric, and invokes a guarded fire-and-observe `_ = GrantProbeCreditSafeAsync(...)` (never unguarded `async void`, catching `OperationCanceledException` and non-OOM exceptions).
  - `WaitUntilReconnectAllowedAsync(CancellationToken)` waits until state leaves `Open` (or cancellation) so reconnects while tripped do not open idle churn streams.
- **Create `EndpointResiliencePipeline.cs`**:
  - Cohesive per-endpoint container holding optional `KillSwitchCoordinator`, `CircuitBreakerGate`, and `EndpointRateLimiter`.
- **Create `EndpointResilienceRegistry.cs`** (`IDisposable`):
  - Builds one isolated `EndpointResiliencePipeline` per endpoint from `ClientConfigurationSnapshot`, `TimeProvider`, and `ILoggerFactory`.
  - Disposes all `KillSwitchCoordinator` and `EndpointRateLimiter` instances cleanly on shutdown.

### 2. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
Zero `Thread.Sleep`; 100% deterministic via `ManualTimeProvider`.
- **Create `EndpointRateLimiterTests.cs`**: `FixedWindow`, `SlidingWindow`, `TokenBucket` burst/refill/rollover, waiter cancellation with zero leak, `WaitForCapacityAsync` pacing, disposal wakes pending waiters cleanly.
- **Create `CircuitBreakerGateTests.cs`**: exact `ActiveThreshold`/`TripThreshold` boundaries, window eviction, `Open` fast-fail & `RetryAfter`, `ResetInterval -> HalfOpen` single-probe exclusion, probe success/failure/ignored outcomes, `Handle`/`Ignore` rules, OTel metrics.
- **Create `KillSwitchCoordinatorTests.cs`**: exact trip ratio, `_heldCredits` accounting at `ConcurrencyLimit = 1` & `4`, `RestartTimeout` timer single-probe credit, straggler isolation during `HalfOpen`, probe success restoring `1 + _heldCredits`, probe failure re-arming timer, ignored probe re-probing, `WaitUntilReconnectAllowedAsync`, disposal.

---

## Wave 2 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
