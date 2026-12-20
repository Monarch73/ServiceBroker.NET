# Wave 1: `ServiceBroker.Net.Client` — All 9 Minor Polish Items

- **Execution Order:** Wave 1 of 4 (sequential `dotnet-implementer`, `Workspace: "inherit"`).
- **Source Findings:** [`docs/todo5.md`](../../todo5.md) Section 1 (`Client` Minors `#1`–`#9`).
- **Prerequisites:** Read [`README.md`](./README.md) and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Pipeline, Options & Coordinator (`Minors #1, #2, #3`)

1. **Minor #1 — [`OutgoingMessagePipeline.cs`](../../../src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs):**
   - Narrow `ExecuteBatchAsync` from 9 to 6 parameters by accepting `in OutgoingDispatchSpec spec` (reusing [`OutgoingDispatchSpec.cs`](../../../src/ServiceBroker.Net.Client/Runtime/OutgoingDispatchSpec.cs)).
   - Validate `spec.OperationType` is non-whitespace and `spec.ExplicitDestination` is non-whitespace when `spec.Kind == OutgoingDispatchKind.Send`.
   - Extract small private helpers for lazy batch initialization (scope/activity/context) and per-item serialization + `long totalBytes` overflow-clamped size checking (`totalBytes > int.MaxValue ? int.MaxValue : (int)totalBytes`).
   - Preserve complete laziness for empty sequences (zero scope entry, zero `typeof(object)` registration, zero Producer `Activity`, zero transport call).
   - Update all 3 callers: [`BrokerSendEndpoint.cs`](../../../src/ServiceBroker.Net.Client/Runtime/BrokerSendEndpoint.cs), [`OutgoingMessageDispatcher.cs`](../../../src/ServiceBroker.Net.Client/Runtime/OutgoingMessageDispatcher.cs), and [`ClientPipelineAndDispatcherRefactorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientPipelineAndDispatcherRefactorUnitTests.cs).
2. **Minor #2 — [`ServiceBrokerClientOptions.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptions.cs) & [`GrpcBrokerTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs):**
   - Keep `public Action<GrpcChannelOptions>? ConfigureGrpcChannel { get; set; }` unchanged (`<EnablePackageValidation>true</EnablePackageValidation>`).
   - Keep runtime handler precedence unchanged (`SocketsHttpHandler` created only when both `HttpHandler` and `HttpClient` are `null`, preserving `Assert.IsNull(channelOpts.HttpHandler)` in [`ClientDuplicationAndConstantsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientDuplicationAndConstantsUnitTests.cs)).
   - Document keep-alive precedence explicitly in XML docs on `GrpcKeepAlivePingDelay`, `GrpcKeepAlivePingTimeout`, and `ConfigureGrpcChannel`, and add an explanatory comment in `GrpcBrokerTransport.cs`.
3. **Minor #3 — [`DeliveryExecutionCoordinator.cs`](../../../src/ServiceBroker.Net.Client/Runtime/DeliveryExecutionCoordinator.cs):**
   - Replace `ClientConfigurationSnapshot` ctor parameter with `TimeSpan deliveryLeaseHeartbeatInterval` (do NOT throw for `<= TimeSpan.Zero` or `Timeout.InfiniteTimeSpan`, which are valid opt-out values).
   - Update callers: [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs) (or DI wiring in Step 4) and [`ClientHostedServiceSplitUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientHostedServiceSplitUnitTests.cs).

---

## Step 2: Stream Tracking & Drain Unification (`Minors #4, #5`)

1. **Minor #4 — [`StreamDeliveryTracker.cs`](../../../src/ServiceBroker.Net.Client/Runtime/StreamDeliveryTracker.cs) & [`ConsumeStreamWorker.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ConsumeStreamWorker.cs):**
   - Make `InFlightTasks` private inside `StreamDeliveryTracker` and expose `TrackInFlight(string deliveryId, Task completionTask)`, `CompleteInFlight(string deliveryId)`, and `SnapshotInFlightTasks()` (returning `IReadOnlyCollection<Task>` or `Task[]`, reused by `WaitForInFlightAsync`).
   - Update `ConsumeStreamWorker.cs` to call `TrackInFlight` / `CompleteInFlight` (retain `ConsumeStreamWorker._inFlightTasks` for cross-reconnect tracking).
   - Update [`ClientHostedServiceSplitUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientHostedServiceSplitUnitTests.cs) (`tracker.InFlightTasks` sites).
2. **Minor #5 — [`ConsumeStreamWorker.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ConsumeStreamWorker.cs) & [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs):**
   - Promote `ConsumeStreamWorker.StreamCloseGraceTimeout` to `internal static readonly TimeSpan StreamCloseGraceTimeout = TimeSpan.FromSeconds(5);` and reuse it in `ServiceBrokerClientHostedService.cs` (remove the duplicate constant).
   - Unify `PumpStreamEventsAsync`'s 4 exit-branch drain waits into a single `finally` block using `bool cancelStreamAbort = true;` and `CancellationToken inFlightWaitToken = CancellationToken.None;`, preserving exact semantics:
     1. Clean EOF while stopping: `cancelStreamAbort = false`, `inFlightWaitToken = abortExecutionToken`, `shouldExit = true`.
     2. `OperationCanceledException` while stopping or aborting: `cancelStreamAbort = false`, `inFlightWaitToken = CancellationToken.None`, `shouldExit = true`.
     3. Non-OOM `Exception` while stopping: `cancelStreamAbort = true`, `inFlightWaitToken = CancellationToken.None`, `shouldExit = true`.
     4. Reconnect (`!shouldExit`): `cancelStreamAbort = true`, `inFlightWaitToken = CancellationToken.None` (cancel `streamAbortCts` and wait BEFORE `TransitionState(Reconnecting)` and `broken.DisposeAsync()`).

---

## Step 3: Transport Interface Cleanup (`Minor #6`)

1. **[`IBrokerConsumeStream.cs`](../../../src/ServiceBroker.Net.Client/Transport/IBrokerConsumeStream.cs) & [`GrpcBrokerConsumeStream.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerConsumeStream.cs):**
   - Remove `ReadDeliveriesAsync`; keep `IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(CancellationToken cancellationToken);` as the sole reading member.
2. **[`IBrokerGrpcTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs) & [`GrpcBrokerTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs):**
   - Collapse the 2-arg and 3-arg `OpenConsumeStreamAsync` overloads into a single signature with `CancellationToken handshakeCancellationToken = default`.
   - Merge the two consecutive cancellation `catch` blocks in `GrpcBrokerTransport.OpenConsumeStreamAsync` using a single combined `when` filter checking `(ex is OperationCanceledException || ex is RpcException { StatusCode: StatusCode.Cancelled }) && (cancellationToken.IsCancellationRequested || handshakeCancellationToken.IsCancellationRequested)`.
3. Update all 15 `IBrokerConsumeStream` test stubs (8 files) and all 27 `IBrokerGrpcTransport` test stubs (18 files) across `src/ServiceBroker.Net.Tests/Unit/`.

---

## Step 4: Formatter Activation, Hosted Service Logging & `*Impl` Renames (`Minors #7, #8, #9`)

1. **Minor #7 — [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs):**
   - Extract `private static TInterface CreateFormatter<TInterface>(Type? customType, Func<TInterface> defaultFactory) where TInterface : class`.
   - Remove null-forgiving `!`, check `Activator.CreateInstance(customType) as TInterface`, and wrap activation/reflection errors (`MissingMethodException`, `MemberAccessException`, `MethodAccessException`, `TargetInvocationException` unwrapping `InnerException`) in `ServiceBrokerConfigurationException`.
2. **Minor #8 — [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs) & [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs):**
   - Inject `ILoggerFactory` into `ServiceBrokerClientHostedService` so `DeliveryExecutionCoordinator` and `ConsumeStreamWorker` log under their own categories (registering `DeliveryLeaseHeartbeater` & `DeliveryExecutionCoordinator` via DI or creating typed loggers via `ILoggerFactory`), keeping `ServiceBrokerClientHostedService` registered ONLY via `AddHostedService<ServiceBrokerClientHostedService>()`.
   - Remove unused `GetEndpointState` / `GetEndpointStates` pass-through methods from `ServiceBrokerClientHostedService`.
   - Update 12 test call sites in [`BlockerRegressionUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/BlockerRegressionUnitTests.cs) and [`Phase5ConcurrencyAndResiliencyUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase5ConcurrencyAndResiliencyUnitTests.cs) to use `IEndpointStreamStateProvider`.
   - Update log-category assertions in [`ClientHostedServiceSplitUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientHostedServiceSplitUnitTests.cs) (`DeliveryExecutionCoordinator` and `ConsumeStreamWorker`).
3. **Minor #9 — Rename `*Impl` Configurators:**
   - Rename `RetryConfiguratorImpl.cs` → `RetryConfigurator.cs` (`RetryConfigurator`) and `DelayedRedeliveryConfiguratorImpl.cs` → `DelayedRedeliveryConfigurator.cs` (`DelayedRedeliveryConfigurator`).
   - Update [`ReceiveEndpointConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ReceiveEndpointConfigurator.cs), [`ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs), [`ClientAndProtocolMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientAndProtocolMajorUnitTests.cs), and [`Phase9ReliabilityUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase9ReliabilityUnitTests.cs).
   - **Keep** `ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes` as a `public static int` property.

---

## Step 5: Tests & Wave 1 Verification Gate

1. Create `src/ServiceBroker.Net.Tests/Unit/Round3MinorPolishUnitTests.cs` (`[TestClass]`, `[TestCategory(TestCategories.Unit)]`) with Wave 1 tests:
   - `CreateFormatter` via `AddServiceBrokerClient`: valid custom formatters, missing parameterless ctor, abstract type, and throwing ctor mapped to `ServiceBrokerConfigurationException`.
   - `StreamDeliveryTracker`: `TrackInFlight`, `CompleteInFlight`, and `SnapshotInFlightTasks` isolation.
   - `DeliveryExecutionCoordinator`: direct `TimeSpan` opt-out (`TimeSpan.Zero` and `Timeout.InfiniteTimeSpan`) succeeds without throwing.
   - `ConsumeStreamWorker`: logs under `ConsumeStreamWorker` category and preserves unified `PumpStreamEventsAsync` drain semantics.
2. Run sequentially:
   - `dotnet --version` (`10.`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --no-build -o obj/pack-check` (then remove `obj/pack-check`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
