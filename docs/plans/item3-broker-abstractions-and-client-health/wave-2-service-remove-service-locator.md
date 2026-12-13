# Wave 2: Remove `BrokerEngine` Service Locator & Inject Direct Dependencies

- **Execution Order:** Wave 2 of 4 (runs **sequentially after Wave 1**, before Wave 3).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Wave 1 must be green. Read [`README.md`](./README.md) and [`wave-1-service-core-abstractions.md`](./wave-1-service-core-abstractions.md).

---

## Goal

Eliminate `BrokerEngine`'s Service-Locator pass-through properties (`Options`, `ConnectionFactory`, `TransactionFactory`, `Transport`, `DialogPool`, `Subscriptions`, `MulticastPublish`), delete its unused `_transport` and `_subscriptionRegistry` fields, refactor all 8 consumers and `SqlQueueReceiveLoop` to inject their dependencies directly via constructors, update affected test constructions, and add isolated DIP unit tests (`ServiceBrokerAbstractionsUnitTests.cs`).

---

## Part 1: Clean Up `BrokerEngine.cs`

In `src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs`:
1. Delete the 7 Service-Locator pass-through properties:
   - `Options`
   - `ConnectionFactory`
   - `TransactionFactory`
   - `Transport`
   - `DialogPool`
   - `Subscriptions`
   - `MulticastPublish`
2. Remove dead fields `_transport` and `_subscriptionRegistry` and remove unused `IServiceBrokerTransport` and `SubscriptionRegistry` constructor parameters (shrinking `BrokerEngine`'s constructor from 9 parameters to 7).
3. Remove unused `InvalidateDialogHandleAsync` once `InitiatorBusCleanerWorker` calls `IDialogPool.InvalidateHandleAsync` directly.
4. **MUST preserve** private field names `_initialized` and `_registeredEndpoints` (`ServiceEngineMajorUnitTests.cs:66-78`).
5. Update `ServiceBrokerServiceExtensions.cs` `BrokerEngine` factory registration to match the 7-parameter constructor (and ensure `ServiceBrokerHealthCheckExtensions.cs` L56–60 resolves `ITopologyStateProvider` and `ISqlConnectionFactory`).

---

## Part 2: Refactor All Consumers & `SqlQueueReceiveLoop` to Direct Injection

1. **`Broker/SqlQueueReceiveLoop.cs`:** Replace `BrokerEngine engine` parameter in `RunAsync` with explicit `(IBrokerTransactionFactory transactionFactory, IServiceBrokerTransport transport, SqlServerTransportOptions options, ...)` while keeping `RunCoreAsync` signature untouched (`ServiceDuplicationAndConstantsUnitTests.cs:110-233`).
2. **`Broker/InitiatorBusCleanerWorker.cs`:** Inject `ITopologyStateProvider`, `IDialogPool`, `IBrokerTransactionFactory`, `IServiceBrokerTransport`, `IOptions<SqlServerTransportOptions>`, `ServiceBrokerSystemMessageHandler`, `ILogger`, `TimeProvider?` — remove `BrokerEngine`, call `_dialogPool.InvalidateHandleAsync(...)` directly.
3. **`Broker/DelayedRetryWorker.cs`:** Inject `ITopologyStateProvider`, `IBrokerMessageDispatcher`, `IDelayedRetryStore`, `IBrokerTransactionFactory`, `IServiceBrokerTransport`, `IOptions<SqlServerTransportOptions>`, `ServiceBrokerSystemMessageHandler`, `ILogger`, `TimeProvider?` — remove `BrokerEngine`.
4. **`Broker/ReplyEndpointManager.cs`:** Inject `ITopologyStateProvider`, `IDialogPool`, `ISubscriptionRegistry`, `IDynamicReplyTopologyStore`, `IBrokerTransactionFactory`, `IServiceBrokerTransport`, `IOptions<SqlServerTransportOptions>`, `ServiceBrokerSystemMessageHandler`, `ILogger?`, `TimeProvider?` — remove `BrokerEngine`.
5. **`Broker/EndpointReceiveCoordinator.cs`:** Inject `ITopologyStateProvider`, `IBrokerMessageDispatcher`, `IBrokerTransactionFactory`, `IServiceBrokerTransport`, `IOptions<SqlServerTransportOptions>`, `ServiceBrokerSystemMessageHandler`, `DelayedRetryScheduler`, `DeadLetterRouter`, `PoisonMessageGuard`, `IMessageSerializer`, `ILogger?`, `TimeProvider?` — remove `BrokerEngine`.
6. **`Grpc/BrokerGrpcService.cs`:** Inject `ITopologyStateProvider`, `IBrokerMessageDispatcher`, `ISubscriptionRegistry`, `IRequestCoordinator`, `IOptions<SqlServerTransportOptions>`, `IMessageSerializer`, `ILogger`, `TimeProvider?` — remove `BrokerEngine` and concrete `ReplyEndpointManager`.
7. **`Health/ServiceBrokerHealthCheck.cs` & `Health/ServiceBrokerHealthCheckExtensions.cs`:** Inject `ITopologyStateProvider` and `ISqlConnectionFactory` (plus `EndpointReceiveCoordinator`, `IHostApplicationLifetime`, `IOptions<ServiceBrokerHealthCheckOptions>?`) — remove `BrokerEngine`.
8. **`Management/ServiceBrokerManagementService.cs`:** Inject `ITopologyStateProvider`, `IBrokerMessageDispatcher`, `ISqlConnectionFactory`, `IServiceBrokerTransport`, `IDialogPool`, `ISubscriptionRegistry`, `IOptions<SqlServerTransportOptions>` (plus `EndpointReceiveCoordinator`, `TopologyProvisioner`, `TopologyScriptGenerator`, `DeadLetterRouter`, `ServiceBrokerSystemMessageHandler`, `IMessageSerializer`, `IOptions<ManagementOptions>`, `IHostEnvironment`, `ILogger`, `TimeProvider?`) — remove `BrokerEngine`. Keep `WITH CLEANUP` exclusively inside `ServiceBrokerManagementService.cs` (`ArchitectureGuardTests.cs:130`).

---

## Part 3: Update Affected Tests (`src/ServiceBroker.Net.Tests`)

Update all 10 existing test files affected by removing `BrokerEngine` pass-through properties and switching consumers to explicit constructor injection:

1. `Unit/BrokerTransactionTriadUnitTests.cs` (`L35-36`): replace `engine.TransactionFactory` check with DI resolution & singleton-identity assertions for `IBrokerTransactionFactory`, `IDialogPool`, `ISubscriptionRegistry`, `IRequestCoordinator`, `ITopologyStateProvider`, and `IBrokerMessageDispatcher`.
2. `Unit/ServiceEngineMajorUnitTests.cs` (`L55-63, L188-204`): update `new BrokerEngine(...)` and `new ReplyEndpointManager(...)` constructors (preserving L66–78 `_initialized`/`_registeredEndpoints` reflection).
3. `Unit/ServiceTransportAndStoresUnitTests.cs` (`L284-296, L364-369, L413-432`): update `new DelayedRetryWorker(...)` and `new ReplyEndpointManager(...)` to pass a clean fake `ITopologyStateProvider` + `IBrokerMessageDispatcher` + `IDialogPool` + `ISubscriptionRegistry`, **eliminating `BrokerEngine` construction and `_initialized` reflection** at L284–296 and L413–424!
4. `Unit/Review3ServiceFixesUnitTests.cs` (`L230-258` and **L303-309**): update direct constructors AND update the manual Kestrel DI container (`L303-309`) to register `ITopologyStateProvider`, `IBrokerMessageDispatcher`, `ISubscriptionRegistry`, `IRequestCoordinator`, and `IOptions<SqlServerTransportOptions>`.
5. `Unit/Phase10ObservabilityUnitTests.cs` (`L337, L344-354`): update `new BrokerEngine(...)`, `new EndpointReceiveCoordinator(...)`, and `new ServiceBrokerHealthCheck(...)`.
6. `Unit/Phase11ManagementAndTestBenchUnitTests.cs` (`L258, L265-282`): update `new BrokerEngine(...)`, `new EndpointReceiveCoordinator(...)`, and `CreateManagementService`.
7. `Integration/Review3ServiceFixesIntegrationTests.cs` (`L204,210,216; L282,289-305; L565,572-588; L683-686; L739,745-763`): replace `engine.Transport.*` with `server.Services.GetRequiredService<IServiceBrokerTransport>()` and update manual constructors for `BrokerEngine`, `EndpointReceiveCoordinator`, `ServiceBrokerManagementService`, and `ServiceBrokerHealthCheck`.
8. `Integration/Phase11ManagementIntegrationTests.cs` (`L430`): replace `engine.Transport.ReceiveBatchAsync` with `server.Services.GetRequiredService<IServiceBrokerTransport>().ReceiveBatchAsync`.
9. `Integration/Phase8TransactionsAndLeaseIntegrationTests.cs` (`L138`): replace `engine.ConnectionFactory.CreateOpenConnectionAsync` with `server.Services.GetRequiredService<ISqlConnectionFactory>().CreateOpenConnectionAsync`.
10. `Performance/Phase12PerformanceTests.cs` (`L475`): replace `server.Services.GetRequiredService<BrokerEngine>().DialogPool.RotationCount` with `server.Services.GetRequiredService<IDialogPool>().RotationCount`.

---

## Part 4: New Isolated Unit Tests (`src/ServiceBroker.Net.Tests/Unit/ServiceBrokerAbstractionsUnitTests.cs`)

Create `ServiceBrokerAbstractionsUnitTests.cs` covering:
1. **DI Singleton Identity & Zero-Duplicate-HostedService:** Verify `AddServiceBrokerService` resolves `IDialogPool == DialogPoolManager`, `ISubscriptionRegistry == SubscriptionRegistry`, `IRequestCoordinator == ReplyEndpointManager == IHostedService` (exact same instance), and `ITopologyStateProvider == IBrokerMessageDispatcher == BrokerEngine`.
2. **No Service-Locator Properties Reflection Guard:** Verify `BrokerEngine` exposes zero public properties of types `SqlServerTransportOptions`, `ISqlConnectionFactory`, `IServiceBrokerTransport`, `IBrokerTransactionFactory`, `DialogPoolManager`, `IDialogPool`, `SubscriptionRegistry`, `ISubscriptionRegistry`, or `MulticastPublishEndpoint`.
3. **Pure Isolated DIP Unit Tests (no `BrokerEngine`, no `DialogPoolManager`, no SQL):**
   - `DeadLetterRouter` tested against a stub `IDialogPool`
   - `MulticastPublishEndpoint` tested against stub `ISubscriptionRegistry` + stub `IDialogPool`
   - `ServiceBrokerHealthCheck` tested against stub `ITopologyStateProvider` + `ISqlConnectionFactory`
   - `InitiatorBusCleanerWorker` tested against stub `ITopologyStateProvider` + stub `IDialogPool` + stub `IBrokerTransactionFactory` + stub `IServiceBrokerTransport`
   - `BrokerGrpcService` (`RegisterEndpoint` & `Request`) tested against stub `IRequestCoordinator` + stub `ISubscriptionRegistry` + stub `ITopologyStateProvider` + stub `IBrokerMessageDispatcher`

---

## Verification Gate (End of Wave 2)

1. `dotnet format --verify-no-changes --no-restore`
2. `dotnet build --no-restore` (zero warnings)
3. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass, including `ServiceBrokerAbstractionsUnitTests`)
