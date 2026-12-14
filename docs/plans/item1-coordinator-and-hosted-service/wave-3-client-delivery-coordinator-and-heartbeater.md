# Wave 3: Client `StreamDeliveryTracker`, `DeliveryLeaseHeartbeater` & `DeliveryExecutionCoordinator`

- **Execution Order:** Wave 3 of 5 (Sequential, runs after Wave 2 gate passes).
- **Subagent:** `dotnet-implementer` (`Workspace: "inherit"`).
- **Goal:** Extract in-flight stream delivery tracking, adaptive lease heartbeating, and per-delivery execution/settlement/credit replenishment out of [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs) into cohesive single-responsibility `internal` classes (`RCS1060`).
- **Prerequisites:** Read [`README.md`](./README.md) and inspect:
  - [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs)
  - [`EndpointStreamStateTracker.cs`](../../../src/ServiceBroker.Net.Client/Runtime/EndpointStreamStateTracker.cs)
  - [`Phase8TransactionsAndLeaseUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase8TransactionsAndLeaseUnitTests.cs)
  - [`Review2ClientFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review2ClientFixesUnitTests.cs)

---

## Step 1: Extract `StreamDeliveryTracker` (`Client/Runtime/`)

Create `src/ServiceBroker.Net.Client/Runtime/StreamDeliveryTracker.cs` (`internal sealed class`, `namespace ServiceBroker.Net.Client.Runtime;`, LF endings):

- Replaces nested `StreamRuntimeState` (`L757`–`L788`).
- Constants at top of class: `private static readonly TimeSpan StreamCloseGraceTimeout = TimeSpan.FromSeconds(5);` (or accept `TimeSpan closeGraceTimeout` parameter passed from worker/hosted service so timeout constants aren't duplicated).
- State:
  - `private int _draining;` (`Volatile.Read` / `Interlocked.Exchange`)
  - `private int _requestsClosing;` (`Volatile.Read` / `Interlocked.Exchange` — prepares the Wave 4 fix for `todo3.md` Minor #1 late-delivery shutdown race after half-close)
  - `private readonly ConcurrentDictionary<string, Task> _inFlightTasks = new(StringComparer.Ordinal);`
  - `private readonly ConcurrentDictionary<string, long> _deliveryLeaseExpiryTicks = new(StringComparer.Ordinal);`
- Methods:
  - `bool IsDraining` / `void MarkDraining()`
  - `bool IsRequestsClosing` / `void MarkRequestsClosing()`
  - `ConcurrentDictionary<string, Task> InFlightTasks` (or explicit `TrackDelivery` / `UntrackDelivery` / `SnapshotInFlightTasks()` methods)
  - **Fix duplicate lease methods (`todo3.md` Client Minor #6):** Replace duplicate `RegisterDelivery` and `UpdateLeaseExpiry` with a single monotonic `public void RecordLeaseExpiry(string deliveryId, DateTimeOffset leaseExpiresAt)` using `_deliveryLeaseExpiryTicks.AddOrUpdate(..., Math.Max(current, leaseExpiresAt.UtcTicks))`.
  - `public DateTimeOffset? TryGetLeaseExpiry(string deliveryId)`
  - `public void UnregisterDelivery(string deliveryId)`
  - `public async Task WaitForInFlightAsync(TimeSpan graceTimeout, TimeProvider timeProvider, CancellationToken cancellationToken)` (awaits snapshot of in-flight tasks bounded by `graceTimeout` on `timeProvider`, swallowing `TimeoutException` / `OperationCanceledException` identically to existing `WaitForStreamInFlightTasksAsync`).

---

## Step 2: Extract `DeliveryLeaseHeartbeater` (`Client/Runtime/`)

Create `src/ServiceBroker.Net.Client/Runtime/DeliveryLeaseHeartbeater.cs` (`internal sealed class`, LF endings):

- Place all heartbeat constants cleanly at the top of the type (`PascalCase`):
  - `private const int AdaptiveHeartbeatLeaseMultiplier = 2;`
  - `private const double MinAdaptiveHeartbeatIntervalMs = 100.0;`
  - `private const double AdaptiveHeartbeatLeaseDivisor = 3.0;`
- Methods:
  - `public Task? StartIfEnabled(IBrokerConsumeStream stream, string deliveryId, DateTimeOffset initialLeaseExpiresAt, TimeSpan configuredInterval, StreamDeliveryTracker deliveryTracker, TimeProvider timeProvider, CancellationToken cancellationToken)`:
    - Returns `null` immediately (allocating **zero** tasks and scheduling **zero** timers, required by `DeliveryHeartbeatLoopOptOutWithInfiniteTimeSpanEmitsZeroHeartbeats`) when `configuredInterval == Timeout.InfiniteTimeSpan || configuredInterval <= TimeSpan.Zero`.
    - Otherwise returns `RunLoopAsync(...)`.
  - `private static async Task RunLoopAsync(...)`:
    - Computes interval via `ComputeInterval(...)`, `await Task.Delay(interval, timeProvider, cancellationToken).ConfigureAwait(false)`, and `await stream.SendHeartbeatAsync(deliveryId, cancellationToken).ConfigureAwait(false)`.
    - Catches `OperationCanceledException` (`break`) and `Exception ex when ex is not OutOfMemoryException` (`break` — **fix `todo3.md` Client Minor #6**: remove dead `_ = ex;`).
  - `internal static TimeSpan ComputeInterval(StreamDeliveryTracker deliveryTracker, string deliveryId, DateTimeOffset fallbackLeaseExpiresAt, TimeSpan configuredInterval, TimeProvider timeProvider)`:
    - Reads latest lease from `deliveryTracker.TryGetLeaseExpiry(deliveryId) ?? fallbackLeaseExpiresAt`.
    - Preserves exact adaptive scaling (`remaining < configured * 2` -> `Math.Max(100ms, remaining / 3.0)` clamped `<= configured`).

---

## Step 3: Extract `DeliveryExecutionCoordinator` (`Client/Runtime/`)

Create `src/ServiceBroker.Net.Client/Runtime/DeliveryExecutionCoordinator.cs` (`internal sealed partial class`, LF endings):

- Constructor parameters: `(MessageDispatcher dispatcher, DeliveryLeaseHeartbeater heartbeater, ClientConfigurationSnapshot config, TimeProvider timeProvider, ILogger logger)` — receives `ILogger<ServiceBrokerClientHostedService>` so `EventId 3003` preserves exact logger category and EventId.
- Method: `public async Task ExecuteDeliveryAsync(ClientEndpointRegistration endpoint, IBrokerConsumeStream stream, StreamDeliveryTracker deliveryTracker, ReceivedClientDelivery delivery, CancellationToken stopAcceptingToken, CancellationToken streamAbortToken)`:
  1. `deliveryTracker.RecordLeaseExpiry(delivery.DeliveryId, delivery.BrokerInfo.LeaseExpiresAt)`.
  2. Start optional heartbeat loop with linked `heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(streamAbortToken)`.
  3. Dispatch `DeliverySettlementRequest settlement = await _dispatcher.DispatchAsync(endpoint, delivery, streamAbortToken).ConfigureAwait(false);` and unconditionally cancel + await + dispose `heartbeatCts` / `heartbeatTask` in `finally`.
  4. `await stream.SendSettlementAsync(settlement, streamAbortToken).ConfigureAwait(false);`
  5. Record ACK downstream metrics (`RecordAckMetrics(endpoint.EndpointName, settlement)` helper) — avoid allocating anything when `DownstreamSends`/`DownstreamPublishes` are empty (`Perf02`/`Perf03`/`Perf07`).
  6. Replenish 1 credit ONLY when `!stopAcceptingToken.IsCancellationRequested && !deliveryTracker.IsDraining && !deliveryTracker.IsRequestsClosing && !streamAbortToken.IsCancellationRequested`, using a linked `CancellationTokenSource(stopAcceptingToken, streamAbortToken)` disposed in `using`.
  7. Suppress `OperationCanceledException` when `stopAcceptingToken.IsCancellationRequested || streamAbortToken.IsCancellationRequested` (never logging `3003`, verified by `Review2ClientFixesUnitTests`); log `EventId 3003` (`LogDeliveryProcessingError`) on all other non-OOM exceptions.
  8. Unconditionally call `deliveryTracker.UnregisterDelivery(delivery.DeliveryId)` in outer `finally` (`Perf07` flat memory across 100k soak).

---

## Step 4: Wire Into `ServiceBrokerClientHostedService.cs` & Add Unit Tests

1. Update [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs):
   - Internally construct `DeliveryLeaseHeartbeater` and `DeliveryExecutionCoordinator` (keeping the 6-parameter hosted service constructor untouched).
   - Delete nested `StreamRuntimeState` and inlined `ProcessDeliveryTrackedAsync`, `ProcessDeliveryAsync`, `StartDeliveryHeartbeatLoopIfEnabled`, `RunDeliveryHeartbeatLoopAsync`, `ComputeHeartbeatInterval`, and `LogDeliveryProcessingError`.
   - Use `StreamDeliveryTracker` in `StreamRuntimeState` slots (full `ConsumeStreamWorker` & `EndpointStreamSession` extraction happens in Wave 4).
2. Create `src/ServiceBroker.Net.Tests/Unit/ClientHostedServiceSplitUnitTests.cs` with unit tests covering:
   - `StreamDeliveryTracker`: monotonic `RecordLeaseExpiry` (longer expiry preserved over shorter initial lease, matching `Math.Max`), `UnregisterDelivery`, `MarkDraining`/`MarkRequestsClosing`, and `WaitForInFlightAsync` timeout & completion.
   - `DeliveryLeaseHeartbeater`: `Timeout.InfiniteTimeSpan` / `Zero` returns `null` with zero timers scheduled on `FakeTimeProvider`; `ComputeInterval` adapts when `remaining < 2 * configured` and clamps to `[100ms, configured]`.
   - `DeliveryExecutionCoordinator`: dispatches delivery, sends ACK/NACK, skips credit grant when `MarkDraining` or `MarkRequestsClosing` or `stopAcceptingToken` is set, suppresses `EventId 3003` on stream/shutdown cancellation, logs `EventId 3003` on unexpected transport failures, and cleans up lease tracking entries in `finally`.

---

## Step 5: Wave 3 Verification Gate

Run (after `dotnet restore /p:NuGetAudit=false` if needed):
1. `dotnet format --verify-no-changes --no-restore` -> exit `0`.
2. `dotnet build --no-restore` -> `0 Warning(s), 0 Error(s)`.
3. `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal` -> all unit tests pass.
