# Wave 2: Split `ReplyEndpointManager`, Decouple `IDialogPool` & Standardize Service DI

- **Execution Order:** Wave 2 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`, after Wave 1 gate passes).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Service` **Major #4** (`ReplyEndpointManager` SRP split & `IDialogPool.ResolveRoutingOptions` ISP removal), **Minor #3** (`ServiceBrokerServiceExtensions` duplicate `AddOptions<T>()` & manual broker DI lambdas), and **Minor #6** partial (`IDialogPool` redundant overloads & `ITopologyModel` parameters on `Broker/` collaborators).
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-service-coordinator-cycle-and-interfaces.md`](./wave-1-service-coordinator-cycle-and-interfaces.md), and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Extract `EndpointRoutingResolver`, Clean `IDialogPool`, Standardize Broker `IOptions` & `ITopologyModel`

1. **Create `src/ServiceBroker.Net.Service/Broker/EndpointRoutingResolver.cs`** (`public sealed class`, full XML docs):
   - Constructor: `public EndpointRoutingResolver(IOptions<SqlServerTransportOptions> options)` (guards null).
   - `public EndpointRoutingOptions? Resolve(string? targetServiceOrEndpoint)` — exact lookup in `_options.EndpointRoutes`, fallback via `TopologyModel.TryExtractEndpointSlugFromServiceUri`.
   - `public int ResolveEffectivePoolSize(string? targetServiceOrEndpoint)` — clamps `Resolve(targetServiceOrEndpoint)?.DialogPoolSizeOverride ?? _options.DialogPoolSize` to `[ServiceBrokerServiceDefaults.MinDialogPoolSize, ServiceBrokerServiceDefaults.MaxDialogPoolSize]`.
2. **Refactor [`IDialogPool.cs`](../../../src/ServiceBroker.Net.Service/Broker/IDialogPool.cs) & [`DialogPoolManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs):**
   - Remove `ResolveRoutingOptions` from `IDialogPool` (moved to `EndpointRoutingResolver`).
   - Collapse the 2 duplicate `AcquireSlotAsync` and 2 duplicate `RecoverBrokenSlotAsync` overloads into single methods each using optional parameters (`string? contractUri = null, CancellationToken cancellationToken = default`) (*Minor #6*).
   - Widen `TopologyModel` method parameters on `IDialogPool` and `DialogPoolManager` (`AcquireSlotAsync`, `RecoverBrokenSlotAsync`, `WarmUpPoolAsync`, `CleanupInvalidatedDialogsAsync`) to `ITopologyModel` (*Minor #6*).
   - Standardize `DialogPoolManager`'s constructor from raw `SqlServerTransportOptions` to `IOptions<SqlServerTransportOptions> options` (*Minor #3*) plus optional `EndpointRoutingResolver? routingResolver = null` (defaulting to `new EndpointRoutingResolver(options)` when null).
3. **Standardize `SubscriptionRegistry`, `MulticastPublishEndpoint`, `DeadLetterRouter`, and `DelayedRetryScheduler`:**
   - [`SubscriptionRegistry.cs`](../../../src/ServiceBroker.Net.Service/Broker/SubscriptionRegistry.cs) & [`MulticastPublishEndpoint.cs`](../../../src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs): change raw `SqlServerTransportOptions` ctor parameter to `IOptions<SqlServerTransportOptions>` (*Minor #3*).
   - Update `MulticastPublishEndpoint.cs`'s 3 positional `AcquireSlotAsync`/`RecoverBrokenSlotAsync` calls (`L113, L141, L155`) to `cancellationToken: cancellationToken`.
   - Widen `TopologyModel` method parameters to `ITopologyModel` on [`MulticastPublishEndpoint.cs`](../../../src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs), [`DeadLetterRouter.cs`](../../../src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs), and [`DelayedRetryScheduler.cs`](../../../src/ServiceBroker.Net.Service/Broker/DelayedRetryScheduler.cs) (*Minor #6*).
4. **Polish stale XML doc comment in [`BrokerEngine.cs`](../../../src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs#L74-L76):**
   - Remove `"connection pool guardrails,"` from `InitializeAsync`'s `<summary>` (cleanup left from Batch 2 moving pool validation to startup).

---

## Step 2: Decompose `ReplyEndpointManager` into Focused Acyclic Collaborators

Split [`ReplyEndpointManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs) (`552` lines, `11` params) into these clean single-responsibility types under `src/ServiceBroker.Net.Service/Broker/` (`RCS1060`, LF endings, full XML docs on `public` types/members):

1. **Create `PendingRequestRegistry.cs`** (`internal sealed class`, 0 constructor deps):
   - Owns `ConcurrentDictionary<Guid, PendingRequest>` and `private int _closed;` flag.
   - `Task<BrokerRequestResult> Register(Guid conversationHandle, Guid requestMessageId, TimeSpan timeout)` (checks `Volatile.Read(ref _closed) != 0` to throw `OperationCanceledException` immediately rather than allowing post-shutdown hangs, creates `TaskCompletionSource<BrokerRequestResult>(RunContinuationsAsynchronously)`).
   - `bool TryRemove(Guid conversationHandle)`
   - `void CompleteReply(Guid conversationHandle, BrokerRequestResult result)`
   - `void CompleteAbandoned(Guid conversationHandle)` (faults with `RequestFaultException`: `"Responder closed the request conversation without sending a response."`)
   - `void CompleteDialogError(Guid conversationHandle, ServiceBrokerErrorInfo error)` (`SqlErrorNumbers.DialogLifetimeExpired` → `RequestTimeoutException`; otherwise `RequestFaultException("SqlServer.ServiceBroker.Error", ...)`)
   - `void CancelAll()` (sets `Interlocked.Exchange(ref _closed, 1)`, drains & cancels all pending TCSs)
   - `int PendingCount { get; }`

2. **Create `ReplyReceiveWorker.cs`** (`internal sealed partial class`, 6 required + 2 optional deps):
   - Constructor: `(IBrokerTransactionFactory transactionFactory, IServiceBrokerTransport transport, IOptions<SqlServerTransportOptions> options, IMessageSerializer serializer, ServiceBrokerSystemMessageHandler systemHandler, PendingRequestRegistry pendingRequests, ILogger<ReplyReceiveWorker>? logger = null, TimeProvider? timeProvider = null)`.
   - `public Task RunAsync(string schemaName, string queueName, CancellationToken stoppingToken)` delegates to `SqlQueueReceiveLoop.RunAsync(...)` with EventIds `4007` (`LogReplyWorkerError`) and `4008` (`LogReplyWorkerRecovered`).
   - `internal Task ProcessReplyBatchAsync(...)` handles system messages (`onEndDialog` → `CompleteAbandoned`, `onDialogError` → `CompleteDialogError`), detects faults (`DetectFaultEnvelope`), queues `CompleteReply` in post-commit `postCommitActions`, deduplicates closed handles with `HashSet<Guid> endedHandles`, and closes completed dialogs.

3. **Create `IReplyEndpointHost.cs`** (`public interface`, full XML docs):
   - `string? ReplyQueueName { get; }`
   - `string? ReplyServiceUri { get; }`
   - `bool IsDynamicReplyEndpoint { get; }`
   - `Task<string> EnsureInitializedAsync(CancellationToken cancellationToken = default);` (returns the initialized non-null `ReplyServiceUri`).

4. **Refactor [`ReplyEndpointManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs)** (`public sealed partial class : IReplyEndpointHost, IHostedService, IDisposable`):
   - Constructor shrinks from **11 params → 6 params** (5 required + 1 optional):
     `(ITopologyStateProvider topologyStateProvider, IDynamicReplyTopologyStore topologyStore, IOptions<SqlServerTransportOptions> options, ReplyReceiveWorker replyWorker, PendingRequestRegistry pendingRequests, ILogger<ReplyEndpointManager>? logger = null)`.
   - Preserves `public const string RequestFaultMessageTypeUrn = RequestFaultPayload.MessageTypeUrn;`, `ReplyQueueName`, `ReplyServiceUri`, `IsDynamicReplyEndpoint`, `StartAsync`, `StopAsync` (calling `_pendingRequests.CancelAll()`, cancelling/awaiting `_workerTask`, and dropping dynamic reply queue/service), `EnsureInitializedAsync`, `LogReplyEndpointReady` (`EventId = 1006`), and `Dispose`.
   - Has **zero** `IDialogPool`, `ISubscriptionRegistry`, `IMessageSerializer`, `ServiceBrokerSystemMessageHandler`, `IBrokerTransactionFactory`, `IServiceBrokerTransport`, or `TimeProvider` dependencies.

5. **Create `RequestReplyCoordinator.cs`** (`public sealed class : IRequestCoordinator`, full XML docs):
   - Constructor (9 required + 1 optional):
     `(IReplyEndpointHost replyEndpointHost, ITopologyStateProvider topologyStateProvider, ISubscriptionRegistry subscriptionRegistry, EndpointRoutingResolver routingResolver, IBrokerTransactionFactory transactionFactory, IServiceBrokerTransport transport, IOptions<SqlServerTransportOptions> options, IMessageSerializer serializer, PendingRequestRegistry pendingRequests, TimeProvider? timeProvider = null)`.
   - Implements `IRequestCoordinator`: delegates `ReplyQueueName` / `ReplyServiceUri` / `IsDynamicReplyEndpoint` to `_replyEndpointHost`, executes `SendRequestAsync` (validating `timeout > 0`, calling `_replyEndpointHost.EnsureInitializedAsync`, registering `_pendingRequests.Register(...)` BEFORE `_transport.SendAsync` + `CommitAsync`, resolving route via `_routingResolver.Resolve(...)`, awaiting `WaitAsync`, and cleaning up via `SafeEndDialogAutonomouslyAsync` on timeout/cancellation), `ResolveRequestTargetServiceUriAsync`, and `SafeEndDialogAutonomouslyAsync`.
   - Has **zero** `IDialogPool`, `IDynamicReplyTopologyStore`, `ServiceBrokerSystemMessageHandler`, or `IHostedService` dependencies.

---

## Step 3: Clean Up `ServiceBrokerServiceExtensions.cs` (*Service Minor #3*)

Refactor [`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs):
1. Collapse duplicate `AddOptions<SqlServerTransportOptions>()` (`L37–40`) and `AddOptions<ManagementOptions>()` (`L42–49`) calls into single chained builders ending with `.ValidateOnStart()`.
2. Replace manual broker lambdas for `DialogPoolManager`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, `DeadLetterRouter`, and `DelayedRetryScheduler` with direct `services.AddSingleton<T>();` calls.
3. Register new collaborators & interfaces cleanly:
   - `services.AddSingleton<EndpointRoutingResolver>();`
   - `services.AddSingleton<PendingRequestRegistry>();`
   - `services.AddSingleton<ReplyReceiveWorker>();`
   - `services.AddSingleton<ReplyEndpointManager>();`
   - `services.AddSingleton<IReplyEndpointHost>(sp => sp.GetRequiredService<ReplyEndpointManager>());`
   - `services.AddSingleton<RequestReplyCoordinator>();`
   - `services.AddSingleton<IRequestCoordinator>(sp => sp.GetRequiredService<RequestReplyCoordinator>());`
   - Keep `AddHostedService(sp => sp.GetRequiredService<ReplyEndpointManager>())` unchanged so `ReplyEndpointManager` remains the hosted service.

---

## Step 4: Tests & Wave 2 Verification Gate

1. Update existing unit & integration test call sites:
   - [`Phase12ProductionReadinessUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase12ProductionReadinessUnitTests.cs#L142-L162): assert `EndpointRoutingResolver.Resolve(...)` alongside `DialogPoolManager.SelectSlot(...)` pool-size override verification.
   - [`BrokerTransactionTriadUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/BrokerTransactionTriadUnitTests.cs#L41-L42) and [`ServiceBrokerAbstractionsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceBrokerAbstractionsUnitTests.cs#L68-L86): assert `IRequestCoordinator` resolves `RequestReplyCoordinator` and `IReplyEndpointHost` resolves `ReplyEndpointManager` (keeping `hostedServices.OfType<ReplyEndpointManager>().Single()`).
   - Update `IDialogPool` test stubs (`ResolveRoutingOptions` removed, collapsed overloads, `ITopologyModel` parameters): [`EndpointReceiveCoordinatorSplitUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/EndpointReceiveCoordinatorSplitUnitTests.cs#L758-L770), [`ServiceBoundariesAndSqlDecouplingUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceBoundariesAndSqlDecouplingUnitTests.cs#L785-L797), and [`ServiceBrokerAbstractionsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceBrokerAbstractionsUnitTests.cs#L605-L647).
   - Update positional `AcquireSlotAsync` / `RecoverBrokenSlotAsync` calls in [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs#L99-L210) to `cancellationToken: TestContext.CancellationToken`.
   - Update direct `new ReplyEndpointManager(...)` tests in [`ServiceEngineMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs#L232-L248), [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs#L434-L481), and [`Review3ServiceFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review3ServiceFixesUnitTests.cs#L253-L325) to wire `PendingRequestRegistry`, `ReplyReceiveWorker`, `ReplyEndpointManager`, and `RequestReplyCoordinator`.
   - Update `DialogPoolManager`, `SubscriptionRegistry`, and `MulticastPublishEndpoint` constructors to pass `IOptions<SqlServerTransportOptions>` across [`Phase10ObservabilityUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase10ObservabilityUnitTests.cs), [`Phase11ManagementAndTestBenchUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase11ManagementAndTestBenchUnitTests.cs), [`Phase12ProductionReadinessUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase12ProductionReadinessUnitTests.cs), [`Review3ServiceFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review3ServiceFixesUnitTests.cs), [`ServiceBrokerAbstractionsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceBrokerAbstractionsUnitTests.cs), [`ServiceEngineMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs), [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs), and [`Review3ServiceFixesIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Review3ServiceFixesIntegrationTests.cs).
2. Expand `src/ServiceBroker.Net.Tests/Unit/ServiceCoordinatorAndReplyDecompositionUnitTests.cs` with Wave 2 tests:
   - `EndpointRoutingResolver` exact key, URI slug extraction fallback, unconfigured null, and effective pool-size clamping.
   - `PendingRequestRegistry`: reply completion, abandoned dialog `RequestFaultException`, `DialogLifetimeExpired` → `RequestTimeoutException`, non-expiry dialog error → `RequestFaultException`, and `CancelAll` cancelling active waiters + failing late `Register` calls immediately with `OperationCanceledException`.
   - `ReplyReceiveWorker.ProcessReplyBatchAsync`: post-commit completion ordering, fault detection (`RequestFault` header / message type), and same-batch Reply+EndDialog deduping.
   - `RequestReplyCoordinator`: timeout/cancellation handle removal + autonomous `SafeEndDialogAutonomouslyAsync`, and reflection checks verifying `IDialogPool` declares no `ResolveRoutingOptions` and `RequestReplyCoordinator` has zero `IDialogPool` dependencies.
   - DI wiring test verifying `IOptions<SqlServerTransportOptions>` / `ManagementOptions` `.ValidateOnStart()` works with single chained builders and all broker singletons resolve cleanly.
3. Run Wave 2 deterministic gate:
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
