# Wave 1: Break `EndpointReceiveCoordinator` Callback Cycle & Separate Read/Write Interfaces

- **Execution Order:** Wave 1 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Service` **Major #3** (`EndpointReceiveCoordinator` manual composition, 14-member `IReceiveCoordinatorCallbacks` cycle, and missing `IReceiveEndpointDiagnostics` / `IEndpointReceiveCoordinator` abstractions).
- **Prerequisites:** Read [`README.md`](./README.md) and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Extract Read/Write Interfaces & `ReceivePipelineState` (`RCS1060`)

Create these 3 single-type files under `src/ServiceBroker.Net.Service/Broker/` with LF endings and `namespace ServiceBroker.Net.Service.Broker;`:

1. **`IReceiveEndpointDiagnostics.cs`** (`public interface`, full XML doc comments on interface & every member):
   - Exposes read-only diagnostic counters and snapshots consumed by `Health/`, `Management/`, and tests:
     - `long ActiveStreamCount { get; }`
     - `long ActiveSqlWorkerCount { get; }`
     - `long LeaseExtensionCount { get; }`
     - `long LeaseExpirationCount { get; }`
     - `long QuarantinedPoisonCount { get; }`
     - `long QueueDisabledDetectionCount { get; }`
     - `long TotalSqlReceiveRoundTrips { get; }`
     - `long GetReceiveBatchCount(string endpointName);`
     - `bool IsQueueDisabled(string endpointName);`
     - `IReadOnlyList<string> GetDisabledEndpoints();`
     - `IReadOnlyList<ConnectedClientStreamDto> GetConnectedClients();`

2. **`IEndpointReceiveCoordinator.cs`** (`internal interface`):
   - Command and stream orchestration contract consumed solely by [`BrokerGrpcService.cs`](../../../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs):
     - `void SetPoisonRollbackThreshold(string endpointName, int threshold);`
     - `Task RunStreamSessionAsync(IConsumeDeliverySession session, CancellationToken callCancellationToken);`

3. **`ReceivePipelineState.cs`** (`internal sealed class : IReceiveEndpointDiagnostics, IDisposable`):
   - Constructor: `public ReceivePipelineState(IOptions<SqlServerTransportOptions> options)` (validates `options` with `ArgumentNullException.ThrowIfNull`).
   - Owns all cross-worker and diagnostic state previously inside `EndpointReceiveCoordinator`:
     - `_globalWorkerSlots` (`SemaphoreSlim(opts.MaxTotalSqlReceiveWorkers, opts.MaxTotalSqlReceiveWorkers)`)
     - `_receiveBatchCounts`, `_poisonThresholds`, `_disabledQueues`, `_connectedStreams`
     - All 7 atomic `long` counters + `_disposed` (`int`)
   - Implements `IReceiveEndpointDiagnostics` plus internal coordination/mutation helpers:
     - `WaitForGlobalWorkerSlotAsync(CancellationToken)` / `ReleaseGlobalWorkerSlot()`
     - `SetPoisonRollbackThreshold(string, int)` / `GetPoisonRollbackThreshold(string)`
     - `RegisterConnectedStream(ConnectedClientStreamDto)` / `UnregisterConnectedStream(string)`
     - `IncrementActiveSqlWorker(string)` / `DecrementActiveSqlWorker(string)` (preserving exact `ServiceBrokerMetrics.AdjustActiveSqlWorkers(+1 / -1)` calls)
     - `IncrementSqlReceiveRoundTrip()` / `IncrementReceiveBatchCount(string)`
     - `MarkQueueDisabled(string, DateTimeOffset)` / `ClearQueueDisabledState(string)`
     - `IncrementLeaseExtension()` / `IncrementLeaseExpiration()` / `IncrementQuarantinedPoison()`
   - `Dispose()`: idempotently disposes `_globalWorkerSlots` using `if (Interlocked.Exchange(ref _disposed, 1) == 0)` so DI container teardown across both `ReceivePipelineState` and the forwarding `IReceiveEndpointDiagnostics` registration never double-disposes.

---

## Step 2: Eliminate `IReceiveCoordinatorCallbacks` & Wire DI Directly

1. **Delete [`src/ServiceBroker.Net.Service/Broker/IReceiveCoordinatorCallbacks.cs`](../../../src/ServiceBroker.Net.Service/Broker/IReceiveCoordinatorCallbacks.cs).**
2. **Refactor [`MessageSettlementProcessor.cs`](../../../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs):**
   - Replace `SqlServerTransportOptions`, `ILogger`, and `IReceiveCoordinatorCallbacks` constructor parameters with DI-injectable types (`public` constructor):
     ```csharp
     public MessageSettlementProcessor(
         ITopologyStateProvider topologyStateProvider,
         IServiceBrokerTransport transport,
         IBrokerMessageDispatcher dispatcher,
         IOptions<SqlServerTransportOptions> options,
         IMessageSerializer serializer,
         DeadLetterRouter deadLetterRouter,
         DelayedRetryScheduler delayedRetryScheduler,
         PoisonMessageGuard poisonGuard,
         ReceivePipelineState pipelineState,
         ILogger<MessageSettlementProcessor>? logger = null,
         TimeProvider? timeProvider = null)
     ```
   - Read `CurrentModel` and `ResolveTargetServiceUri(...)` from `_topologyStateProvider` directly; increment lease expirations and quarantined poison counts on `_pipelineState`; default `_logger` to `NullLogger<MessageSettlementProcessor>.Instance`.
3. **Refactor [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs):**
   - Replace `SqlServerTransportOptions`, `ILogger`, and `IReceiveCoordinatorCallbacks` constructor parameters (`public` constructor):
     ```csharp
     public EndpointReceiveWorker(
         ITopologyStateProvider topologyStateProvider,
         IBrokerTransactionFactory transactionFactory,
         IServiceBrokerTransport transport,
         IOptions<SqlServerTransportOptions> options,
         IMessageSerializer serializer,
         ServiceBrokerSystemMessageHandler systemHandler,
         PoisonMessageGuard poisonGuard,
         MessageSettlementProcessor settlementProcessor,
         ReceivePipelineState pipelineState,
         ILogger<EndpointReceiveWorker>? logger = null,
         TimeProvider? timeProvider = null)
     ```
   - Read `_topologyStateProvider.CurrentModel.SchemaName` directly; delegate worker slots, round trips, batch counts, poison thresholds, and queue disabled state to `_pipelineState`; default `_logger` to `NullLogger<EndpointReceiveWorker>.Instance`.
4. **Refactor [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs):**
   - Change declaration to `internal sealed partial class EndpointReceiveCoordinator : IEndpointReceiveCoordinator` (keep constructor `public` for MS DI).
   - Shrink constructor from **13 parameters → 7 parameters** (5 required + 2 optional):
     ```csharp
     public EndpointReceiveCoordinator(
         ITopologyStateProvider topologyStateProvider,
         ReceivePipelineState pipelineState,
         EndpointReceiveWorker receiveWorker,
         IOptions<SqlServerTransportOptions> options,
         IHostApplicationLifetime hostLifetime,
         ILogger<EndpointReceiveCoordinator>? logger = null,
         TimeProvider? timeProvider = null)
     ```
   - Remove `IDisposable`, remove manual `new MessageSettlementProcessor(...)` and `new EndpointReceiveWorker(...)`, remove all 14 `IReceiveCoordinatorCallbacks` explicit implementations, and remove redundant diagnostic properties/methods (so only `SetPoisonRollbackThreshold` and `RunStreamSessionAsync` remain on the coordinator).
   - Update `RunStreamSessionAsync` to register/unregister connected streams and increment lease extensions via `_pipelineState`, preserving exact `AbandonAllPending`, `ReadClientEventsLoopAsync`, `AwaitSessionDrainOrAbortAsync`, and `finally` shutdown ordering.

---

## Step 3: Update Outer Consumers & DI Wiring

1. **[`Grpc/BrokerGrpcService.cs`](../../../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs):** Depend on `IEndpointReceiveCoordinator` instead of concrete `EndpointReceiveCoordinator`.
2. **[`Health/ServiceBrokerHealthCheck.cs`](../../../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs) & [`Health/ServiceBrokerHealthCheckExtensions.cs`](../../../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheckExtensions.cs#L60):** Depend on / resolve `IReceiveEndpointDiagnostics` instead of `EndpointReceiveCoordinator`.
3. **[`Management/PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs):** Depend on `IReceiveEndpointDiagnostics` instead of `EndpointReceiveCoordinator`.
4. **[`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs):** Register in DI:
   ```csharp
   services.AddSingleton<ReceivePipelineState>();
   services.AddSingleton<IReceiveEndpointDiagnostics>(sp => sp.GetRequiredService<ReceivePipelineState>());
   services.AddSingleton<MessageSettlementProcessor>();
   services.AddSingleton<EndpointReceiveWorker>();
   services.AddSingleton<EndpointReceiveCoordinator>();
   services.AddSingleton<IEndpointReceiveCoordinator>(sp => sp.GetRequiredService<EndpointReceiveCoordinator>());
   ```

---

## Step 4: Tests & Wave 1 Verification Gate

1. Update direct constructor call sites in tests:
   - [`EndpointReceiveCoordinatorSplitUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/EndpointReceiveCoordinatorSplitUnitTests.cs#L404-L541): construct `ReceivePipelineState`, `MessageSettlementProcessor`, `EndpointReceiveWorker`, `EndpointReceiveCoordinator`, assert diagnostics on `ReceivePipelineState`, and delete `StubCoordinatorCallbacks`.
   - [`Phase10ObservabilityUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase10ObservabilityUnitTests.cs#L344-L358): pass `ReceivePipelineState` to `ServiceBrokerHealthCheck`.
   - [`ServiceBrokerAbstractionsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceBrokerAbstractionsUnitTests.cs#L274-L412): pass `IReceiveEndpointDiagnostics` / `ReceivePipelineState` to `ServiceBrokerHealthCheck`, and register `IEndpointReceiveCoordinator` in DI for `BrokerGrpcService`.
   - [`Review3ServiceFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review3ServiceFixesUnitTests.cs#L240-L272) and [`ServiceBoundariesAndSqlDecouplingUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceBoundariesAndSqlDecouplingUnitTests.cs#L418-L438): pass `IEndpointReceiveCoordinator` (coordinator or minimal stub) to `BrokerGrpcService`.
   - [`Review3ServiceFixesIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Review3ServiceFixesIntegrationTests.cs#L652-L746): resolve/pass `IReceiveEndpointDiagnostics` and `ReceivePipelineState`.
2. Switch DI-resolved coordinator diagnostics in integration & performance tests to `IReceiveEndpointDiagnostics`:
   - [`Phase5ConcurrencyAndReliabilityIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Phase5ConcurrencyAndReliabilityIntegrationTests.cs#L370-L371)
   - [`Phase8TransactionsAndLeaseIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Phase8TransactionsAndLeaseIntegrationTests.cs#L240-L315)
   - [`Phase9ReliabilityIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Phase9ReliabilityIntegrationTests.cs#L245-L768)
   - [`Review3ServiceFixesIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Review3ServiceFixesIntegrationTests.cs#L250-L251)
   - [`Phase12PerformanceTests.cs`](../../../src/ServiceBroker.Net.Tests/Performance/Phase12PerformanceTests.cs#L354-L397)
3. Create `src/ServiceBroker.Net.Tests/Unit/ServiceCoordinatorAndReplyDecompositionUnitTests.cs` (`[TestClass]`, `[TestCategory(TestCategories.Unit)]`) with Wave 1 unit tests:
   - `ReceivePipelineState` counters (`Increment*`), `SetPoisonRollbackThreshold` / `GetPoisonRollbackThreshold`, `MarkQueueDisabled` / `ClearQueueDisabledState`, stream register/unregister snapshots, and idempotent `Dispose()`.
   - Reflection & boundary checks: `IReceiveCoordinatorCallbacks` no longer exists in assembly; `IReceiveEndpointDiagnostics` declares zero mutation methods; `BrokerGrpcService`, `ServiceBrokerHealthCheck`, and `PipelineDiagnosticsService` constructors depend only on `IEndpointReceiveCoordinator` / `IReceiveEndpointDiagnostics` (not concrete `EndpointReceiveCoordinator`); `AddServiceBrokerService` resolves `IReceiveEndpointDiagnostics` as `ReceivePipelineState` and `IEndpointReceiveCoordinator` as `EndpointReceiveCoordinator`.
4. Run Wave 1 deterministic gate:
   - `dotnet --version` (`10.`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
