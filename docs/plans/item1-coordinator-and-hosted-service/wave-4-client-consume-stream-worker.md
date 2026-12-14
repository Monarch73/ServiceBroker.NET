# Wave 4: Client `ConsumeStreamWorker` & Thin `ServiceBrokerClientHostedService`

- **Execution Order:** Wave 4 of 5 (Sequential, runs after Wave 3 gate passes).
- **Subagent:** `dotnet-implementer` (`Workspace: "inherit"`).
- **Goal:** Extract `ConsumeStreamWorker` (per [`docs/spec/03-architecture.md`](../../spec/03-architecture.md) §2.2 & §4) from [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs), close the graceful-shutdown late-delivery race (`todo3.md` Minor #1), widen `EventId 2005`/`4004` durations to `long` (`todo3.md` Minor #6), parallelize session finalization, and reduce `ServiceBrokerClientHostedService` to thin multi-endpoint `IHostedService` orchestration (~160–200 lines).
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-3-client-delivery-coordinator-and-heartbeater.md`](./wave-3-client-delivery-coordinator-and-heartbeater.md), and inspect:
  - [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs) (post-Wave 3)
  - `src/ServiceBroker.Net.Tests/Unit/ClientHostedServiceSplitUnitTests.cs` (created in Wave 3)
  - [`BlockerRegressionUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/BlockerRegressionUnitTests.cs)
  - [`Review2ClientFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review2ClientFixesUnitTests.cs)

---

## Step 1: Create `ConsumeStreamWorker.cs` (`Client/Runtime/`)

Create `src/ServiceBroker.Net.Client/Runtime/ConsumeStreamWorker.cs` (`internal sealed partial class`, `namespace ServiceBroker.Net.Client.Runtime;`, LF endings, `RCS1060`), replacing the nested `EndpointStreamSession` class and moving per-endpoint supervision/pump/teardown out of `ServiceBrokerClientHostedService`:

1. **Constants at top of type (`PascalCase`):**
   - `private static readonly TimeSpan StreamCloseGraceTimeout = TimeSpan.FromSeconds(5);`
2. **Constructor Dependencies:**
   - `ClientEndpointRegistration endpoint`
   - `IBrokerGrpcTransport transport`
   - `DeliveryExecutionCoordinator deliveryCoordinator`
   - `EndpointStreamStateTracker stateTracker`
   - `TimeProvider timeProvider`
   - `ILogger logger` (`ILogger<ServiceBrokerClientHostedService>` to preserve logger category & EventIds)
3. **Owned Per-Endpoint State:**
   - `_currentStream`: `IBrokerConsumeStream?` (`Volatile.Read` / `Interlocked.Exchange`)
   - `_activeTracker`: `StreamDeliveryTracker?` (`Volatile.Read` / `Interlocked.Exchange` — points to the currently connected stream's `StreamDeliveryTracker` so `CompleteRequestsAsync()` can flip `MarkRequestsClosing()` BEFORE closing the request stream)
   - `_inFlightTasks`: `ConcurrentDictionary<string, Task>` (`StringComparer.Ordinal`)
   - `PumpTask`: `Task?`
4. **Core Lifecycle Methods:**
   - `Task ConnectInitialAsync(CancellationToken abortExecutionToken, CancellationToken startupToken)`:
     - Calls `_transport.RegisterEndpointAsync(Endpoint, startupToken)` and `_transport.OpenConsumeStreamAsync(Endpoint, abortExecutionToken, startupToken)`.
     - Catches `Exception ex when ex is not OperationCanceledException and not OutOfMemoryException and not ServiceBrokerConfigurationException` -> logs `EventId 4001`, transitions/sets `EndpointStreamState.Reconnecting`, and does NOT rethrow (preserving non-blocking startup on broker outage).
     - Otherwise sets `EndpointStreamState.Connected`, increments `ServiceBrokerMetrics.AdjustActiveGrpcStreams(Endpoint.EndpointName, +1)`, and stores stream.
   - `void StartSupervisor(CancellationToken stopAcceptingToken, CancellationToken abortExecutionToken)`: sets `PumpTask = RunSupervisorLoopAsync(stopAcceptingToken, abortExecutionToken)`.
   - `Task RunSupervisorLoopAsync(...)`:
     - When `_currentStream is null`, calls `TryReconnectStreamAsync(reconnectAttempt, stopAcceptingToken, abortExecutionToken)`:
       - Computes `TimeSpan delay = ClientReconnectBackoff.ComputeDelay(reconnectAttempt, _reconnectMinDelay, _reconnectMaxDelay)`.
       - Logs `EventId 4004` (`LogReconnectAttempt`) with **`long delayMs = (long)delay.TotalMilliseconds`** (`todo3.md` Minor #6 fix).
       - Awaits `Task.Delay(delay, _timeProvider, stopAcceptingToken)`.
       - Replays `_transport.RegisterEndpointAsync(Endpoint, stopAcceptingToken)` and starts `OpenConsumeStreamAsync(Endpoint, abortExecutionToken, stopAcceptingToken)` + `.WaitAsync(stopAcceptingToken)`, invoking `ObserveAndDisposeLateOpenStreamAsync(openTask)` if `stopAcceptingToken` cancels mid-open (`Review2ClientFixesUnitTests:243`).
       - Atomically promotes `_stateTracker.TryTransitionState(Endpoint.EndpointName, EndpointStreamState.Reconnecting, EndpointStreamState.Connected)` (disposing & exiting if `false` or stopping).
       - Increments `AdjustActiveGrpcStreams(..., +1)`, stores `_currentStream`, double-checks `stopAcceptingToken` (`SafeSendDrainAsync` + `CompleteRequestsAsync` + exit), resets `reconnectAttempt = 0`, logs `EventId 4002` (`LogConnectivityRecovered`).
     - Calls `PumpStreamEventsAsync(activeStream, stopAcceptingToken, abortExecutionToken)` inside shallow helper:
       - Allocates per-stream `var deliveryTracker = new StreamDeliveryTracker()` and sets `_activeTracker = deliveryTracker`.
       - Creates linked `streamAbortCts = CancellationTokenSource.CreateLinkedTokenSource(abortExecutionToken)`.
       - Consumes `await foreach (ConsumeServerEvent serverEvent in activeStream.ReadEventsAsync(abortExecutionToken))`:
         - `ServerDraining`: `deliveryTracker.MarkDraining()`, logs `4005`.
         - `LeaseExtended`: `deliveryTracker.RecordLeaseExpiry(serverEvent.DeliveryId, serverEvent.NewLeaseExpiresAt)`, logs `2006`.
         - `Delivery`:
           - **Graceful-shutdown late-delivery fix (`todo3.md` Minor #1):** Check `if (deliveryTracker.IsRequestsClosing || abortExecutionToken.IsCancellationRequested) continue;` BEFORE creating/tracking/invoking `DeliveryExecutionCoordinator`! This ensures late deliveries arriving during the post-`CompleteRequestsAsync` half-close window never invoke `IConsumer<T>` only to fail `SendSettlementAsync` and log spurious `EventId 3003` errors.
           - Otherwise synchronously creates `TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)`, inserts into `_inFlightTasks` and `deliveryTracker.InFlightTasks`, and launches unawaited tracked dispatch through `DeliveryExecutionCoordinator`.
       - **Abrupt stream drop / EOF cleanup invariant:** On stream failure (or non-stopping EOF), cancels `streamAbortCts` and awaits `deliveryTracker.WaitForInFlightAsync(StreamCloseGraceTimeout, _timeProvider, CancellationToken.None)` **before** setting `_activeTracker = null`, transitioning `Reconnecting` (`-1` `ActiveGrpcStreams`), swapping stream to `null`, and calling `activeStream.DisposeAsync()` (`ClientAndProtocolMajorUnitTests:70`).
   - `IEnumerable<Task> SnapshotInFlightTasks()` -> returns `_inFlightTasks.Values`.
   - `Task SendDrainAsync()` -> `SafeSendDrainAsync`.
   - `Task CompleteRequestsAsync()` -> **sets `Volatile.Read(ref _activeTracker)?.MarkRequestsClosing()` first**, then sends `SafeCompleteRequestsAsync`.
   - `Task AwaitPumpExitAsync()` / `Task AbortAndDisposeImmediatelyAsync()` (for startup failure cleanup) / `Task FinalizeAsync(TimeSpan cleanupWaitTimeout)`:
     - Transitions state to `Stopped` (`-1` `ActiveGrpcStreams` if leaving `Connected`), swaps `_currentStream` to `null`, calls `DisposeAsync`.
5. **Moved `[LoggerMessage]` definitions (`EventId` + logger category preserved):**
   - `2006` (`DeliveryLeaseExtended`), `4001` (`TransientOutageDetected`), `4002` (`ConnectivityRecovered`), `4003` (`LogStreamClosedByServer`), `4004` (`LogReconnectAttempt` with **`long delayMs`**), `4005` (`ServerDrainingReceived`).

---

## Step 2: Slim `ServiceBrokerClientHostedService.cs` (`Client/Runtime/`)

Refactor [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs) down to **~160–200 lines**:

- Keep constructor signature (6 parameters) and `GetEndpointState` / `GetEndpointStates` / `StartAsync` / `StopAsync` / `Dispose` signatures untouched.
- Keep `ImmediateRetryWarningThreshold`, `StreamCloseGraceTimeout`, and `FinalCleanupWaitTimeout` constants at the top of the type.
- Keep `_workers`: `ConcurrentDictionary<string, ConsumeStreamWorker>` (`StringComparer.OrdinalIgnoreCase`).
- Delete nested `EndpointStreamSession`, supervisor/reconnect helpers, and stream-event `[LoggerMessage]` declarations moved to `ConsumeStreamWorker`.
- **Widen `EventId 2005` duration (`todo3.md` Minor #6):** Change `totalDelaySeconds` parameter type on `LogLongImmediateRetryDelayWarning` (`EventId 2005`) from `int` to `long`, passing `(long)maxImmediateDelay.TotalSeconds`.
- **Clean parallel `StopAsync` finalization:**
  1. Snapshot `workers = _workers.Values.ToArray()`. If empty -> `Dispose()` and return.
  2. Cancel `_stopAcceptingCts` and send `Drain` frames via `Task.WhenAll(workers.Select(static w => w.SendDrainAsync()))`.
  3. Re-snapshot `workers.SelectMany(static w => w.SnapshotInFlightTasks())` in loop until empty (or `ShutdownTimeout` expires -> cancel `_abortExecutionCts`).
  4. Send `CompleteRequestsAsync()` in parallel across all workers (atomically flipping `MarkRequestsClosing()` before half-closing), then await `Task.WhenAll(workers.Select(static w => w.AwaitPumpExitAsync()))` bounded by `StreamCloseGraceTimeout` (cancelling `_abortExecutionCts` on timeout/cancel).
  5. Finalize: cancel `_abortExecutionCts`, await `Task.WhenAll` on all remaining worker pump tasks AND remaining in-flight tasks bounded by a single `FinalCleanupWaitTimeout` (replacing sequential per-session 2s waits), run `await Task.WhenAll(workers.Select(w => w.FinalizeAsync()))`, clear `_workers` and `_stateTracker`, call `Dispose()`.
- **Preserve DI Guardrail:** Do NOT change [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs); `ServiceBrokerClientHostedService` remains registered strictly as `IHostedService`.

---

## Step 3: Expand `ClientHostedServiceSplitUnitTests.cs`

Add unit tests to `src/ServiceBroker.Net.Tests/Unit/ClientHostedServiceSplitUnitTests.cs` verifying:
1. Late `ConsumeServerEventKind.Delivery` arriving after `CompleteRequestsAsync()` is ignored without invoking `IConsumer<T>`, sending a settlement, or logging `EventId 3003` (`todo3.md` Minor #1 fix).
2. `ConsumeStreamWorker` reconnect replays `RegisterEndpointAsync`, uses `TryTransitionState(Reconnecting -> Connected)`, and handles hung `OpenConsumeStreamAsync` cancellation without leaking streams.
3. Abrupt stream failure cancels in-flight delivery token and completes in-flight waiting before disposing the dropped stream.
4. `LogLongImmediateRetryDelayWarning` (`EventId 2005`) and `LogReconnectAttempt` (`EventId 4004`) accept `long` delay arguments without overflow.

---

## Step 4: Wave 4 Verification Gate (Including Package Validation)

Run (after `dotnet restore /p:NuGetAudit=false` if needed):
1. `dotnet format --verify-no-changes --no-restore` -> exit `0`.
2. `dotnet build --no-restore` -> `0 Warning(s), 0 Error(s)`.
3. `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --no-build -o obj/pack-check` and `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --no-build -o obj/pack-check` -> both succeed with `0` package-validation errors (then delete temporary `obj/pack-check` folder).
4. `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal` -> all unit tests pass (including `ClientHealthCheckUnitTests` and `ClientHostedServiceSplitUnitTests`).
