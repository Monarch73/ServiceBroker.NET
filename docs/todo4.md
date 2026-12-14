# Post-Remediation Clean Code & Clean Architecture Review (Round 2)

- **Overall Verdict:** `CHANGES_REQUESTED`
- **Scope:** [`src/ServiceBroker.Net.Client`](../src/ServiceBroker.Net.Client) and [`src/ServiceBroker.Net.Service`](../src/ServiceBroker.Net.Service) (independent read-only `dotnet-clean-reviewer` audits conducted after completing Item #1–#5 remediations from [`todo3.md`](./todo3.md))
- **Calibration Baseline:** [`docs/spec/03-architecture.md`](./spec/03-architecture.md) and [`csharp14-dotnet10-standards.md`](../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)

---

## 1. `src/ServiceBroker.Net.Client` — `CHANGES_REQUESTED` (`0` Blocker, `4` Major, `9` Minor)

### High-Level Summary
`ServiceBroker.Net.Client` maintains clean project-level boundaries (zero SQL Server coupling, all generated Protobuf and `Grpc.Core` types isolated inside `Transport/`). Prior refactorings cleanly decomposed consume-stream supervision (`ServiceBrokerClientHostedService`, `ConsumeStreamWorker`, `DeliveryExecutionCoordinator`, `DeliveryLeaseHeartbeater`, `EndpointStreamStateTracker`, `StreamDeliveryTracker`), removed `IBus` downcasting via `IScopedClientDispatcher`, and decoupled health checks through `IEndpointStreamStateProvider`. Four **Major** SOLID/complexity issues remain—including the two previously deferred majors (`todo3.md` Client Major #6 `GrpcBrokerTransport` and Major #7 `ServiceBrokerClientConfigurator`), plus static pipeline parameter/constructor bloat and remaining complexity in `MessageDispatcher`.

### Blocker
*None.*

### Major

1. **Static procedural `OutgoingMessagePipeline` causing parameter-list bloat (13–16 args), constructor bloat (8–11 deps), and duplicated `ClientRequestClient` creation**
   - **Location:**
     - [`src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs`](../src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs#L33-L119) (`L33–119`, `L222–231`)
     - [`src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs`](../src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs#L15-L26) (`L15–26`, `L137–169`)
     - [`src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs`](../src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs#L25-L49)
     - [`src/ServiceBroker.Net.Client/Runtime/ScopedRequestClient.cs`](../src/ServiceBroker.Net.Client/Runtime/ScopedRequestClient.cs#L13-L60)
     - [`src/ServiceBroker.Net.Client/Runtime/ClientBus.cs`](../src/ServiceBroker.Net.Client/Runtime/ClientBus.cs#L13-L22) (`L13–22`, `L43–56`)
     - [`src/ServiceBroker.Net.Client/Runtime/GrpcSendEndpoint.cs`](../src/ServiceBroker.Net.Client/Runtime/GrpcSendEndpoint.cs#L14-L22)
     - [`src/ServiceBroker.Net.Client/Runtime/BufferedSendEndpoint.cs`](../src/ServiceBroker.Net.Client/Runtime/BufferedSendEndpoint.cs#L13-L21)
   - **Category:** `SOLID` | `Complexity` | `CleanCode`
   - **Issue:** `OutgoingMessagePipeline.ExecuteSingleAsync` takes 16 parameters (including boolean control flags `isPublish` and `startProduceActivity`, redundant scope parameters, and a 5-parameter callback) and `ExecuteBatchAsync` takes 13 parameters. Because `OutgoingMessagePipeline` is `static`, six runtime classes carry and thread 8–11 constructor parameters solely to pass the same five singletons (`IServiceScopeFactory`, `ClientConfigurationSnapshot`, `MessageTypeRegistry`, `IMessageSerializer`, `TimeProvider`) down into it. Additionally, `ClientBus.CreateRequestClient<TRequest>` and `ScopedRequestClient<TRequest>.CreateInner` duplicate `RequestClients` lookup and `ClientRequestClient<TRequest>` creation, `ClientRequestClient.ExecuteRequestAsync` captures and mutates local `rawResponse` via a side-effecting lambda, and `OutgoingMessagePipeline.EnterScope` duplicates `FilterExecutionScope.Enter`'s scope check.
   - **Refactoring:** Convert `OutgoingMessagePipeline` into an injectable internal singleton service holding those 5 singletons and accepting a compact `OutgoingDispatchSpec` (or typed `ExecuteSendAsync` / `ExecutePublishAsync` / `ExecuteRequestAsync<TResult>` methods); extract an internal `RequestClientFactory` so `ClientBus` drops from 8 dependencies to 2 and `ScopedRequestClient<TRequest>` drops from 9 dependencies to 3.

2. **`GrpcBrokerTransport.cs` violates SRP (626 lines, nested 261-line `internal` stream class, mixed Protobuf mapping, and 6x duplicated RPC exception boilerplate) — *(`todo3.md` Client Major #6)***
   - **Location:** [`src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs`](../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs#L73-L625)
   - **Category:** `SOLID` | `CleanCode` | `Complexity`
   - **Issue:** Combines `GrpcBrokerTransport` (`L16–364`) and a 261-line nested `GrpcBrokerConsumeStream` (`L365–625`) implementing `IBrokerConsumeStream` with its own `SemaphoreSlim` write lock and disposal state machine. All six unary RPC methods duplicate identical `RpcException` cancellation/translation `catch` blocks, and Protobuf wire mapping (`ToProtoOutgoing`, frame translations, and `Environment.MachineName` read on `L483`) is interleaved with stream synchronization and gRPC I/O.
   - **Refactoring (Planned in [`plans/item6-7-client-transport-and-configurator/`](./plans/item6-7-client-transport-and-configurator/README.md)):** Promote `GrpcBrokerConsumeStream` to `Transport/GrpcBrokerConsumeStream.cs`, extract Protobuf mapping into `Transport/GrpcProtoMapper.cs` (passing host name explicitly), and consolidate unary RPC exception handling into zero-allocation `ExecuteUnaryRpcAsync` helpers.

3. **`MessageDispatcher.ExecuteAttemptWithRetriesAsync` is a 135-line deeply nested orchestrator and splits settlement creation with `DeliveryFailureSettlementFactory`**
   - **Location:**
     - [`src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs`](../src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs#L171-L376)
     - [`src/ServiceBroker.Net.Client/Runtime/DeliveryFailureSettlementFactory.cs`](../src/ServiceBroker.Net.Client/Runtime/DeliveryFailureSettlementFactory.cs#L13-L123)
   - **Category:** `Complexity` | `SOLID`
   - **Issue:** `ExecuteAttemptWithRetriesAsync` (`L242–376`, 135 lines, 4–5 nesting levels) mixes consumer-group preparation, `AsyncServiceScope`/`AtomicOutgoingBuffer` lifecycle, consumer invocation, Tier 1 immediate retry backoff/telemetry, and terminal settlement. Expired-message and unhandled-message `DeliverySettlementRequest` instances are built inline in `MessageDispatcher` (`L171–190`, `L216–240`) rather than inside `DeliveryFailureSettlementFactory`.
   - **Refactoring:** Extract `ExecuteSingleAttemptAsync` and `TryScheduleImmediateRetryAsync`, and consolidate expired/unhandled settlement construction into `DeliverySettlementFactory`.

4. **`ServiceBrokerClientConfigurator.BuildSnapshot` is a 141-line multi-responsibility method and nests `ReceiveEndpointConfiguratorImpl` — *(`todo3.md` Client Major #7)***
   - **Location:** [`src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs`](../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs#L198-L426)
   - **Category:** `SOLID` | `Complexity`
   - **Issue:** `BuildSnapshot` (`L198–338`, 141 lines) mixes options materialization/validation, explicit message type registration, convention binding (mutating `_endpoints` and `ReceiveEndpointConfiguratorImpl._consumerTypes` in-place, making `BuildSnapshot` non-idempotent), and endpoint validation/compilation, while nesting a 57-line `ReceiveEndpointConfiguratorImpl` (`L370–426`).
   - **Refactoring (Planned in [`plans/item6-7-client-transport-and-configurator/`](./plans/item6-7-client-transport-and-configurator/README.md)):** Promote `ReceiveEndpointConfigurator` to `Configuration/ReceiveEndpointConfigurator.cs`, extract `ClientConfigurationValidator`, and make `BuildSnapshot` pure/non-mutating over cloned working copies.

### Minor

1. **Public `ServiceBrokerClientOptions.ConfigureGrpcChannel` leaks `GrpcChannelOptions` and interacts silently with keep-alive settings (`Architecture`)**
   - **Location:** [`ServiceBrokerClientOptions.cs`](../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptions.cs#L59-L60) & [`GrpcBrokerTransport.cs`](../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs#L39-L51)
   - **Issue:** Exposes `Grpc.Net.Client.GrpcChannelOptions` directly on the public API; setting `HttpHandler` or `HttpClient` inside the callback silently skips `GrpcKeepAlivePingDelay` and `GrpcKeepAlivePingTimeout`.
   - **Refactoring:** Prefer SDK-owned TLS/handler options on `ServiceBrokerClientOptions`, or document keep-alive precedence and pre-initialize defaults before invoking the callback.

2. **`DeliveryExecutionCoordinator` injects the full `ClientConfigurationSnapshot` for a single `TimeSpan` (`SOLID`)**
   - **Location:** [`DeliveryExecutionCoordinator.cs`](../src/ServiceBroker.Net.Client/Runtime/DeliveryExecutionCoordinator.cs#L16-L58)
   - **Refactoring:** Inject `TimeSpan deliveryLeaseHeartbeatInterval` directly instead of the full snapshot.

3. **`StreamDeliveryTracker` exposes mutable `ConcurrentDictionary InFlightTasks` alongside `ConsumeStreamWorker._inFlightTasks` (`CleanCode`)**
   - **Location:** [`StreamDeliveryTracker.cs`](../src/ServiceBroker.Net.Client/Runtime/StreamDeliveryTracker.cs#L19) & [`ConsumeStreamWorker.cs`](../src/ServiceBroker.Net.Client/Runtime/ConsumeStreamWorker.cs#L27) (`L326–327`, `L353–354`)
   - **Refactoring:** Encapsulate in-flight tracking behind `TrackInFlight`, `CompleteInFlight`, and `SnapshotInFlightTasks` methods.

4. **Duplicated `StreamCloseGraceTimeout` constant and repeated wait branches in `ConsumeStreamWorker.PumpStreamEventsAsync` (`CleanCode` | `Complexity`)**
   - **Location:** [`ConsumeStreamWorker.cs`](../src/ServiceBroker.Net.Client/Runtime/ConsumeStreamWorker.cs#L17) (`L215–281`) & [`ServiceBrokerClientHostedService.cs`](../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs#L16)
   - **Refactoring:** Share a single `StreamCloseGraceTimeout` constant and unify the in-flight drain wait inside `PumpStreamEventsAsync`'s `finally` block.

5. **Redundant interface members on `IBrokerConsumeStream` and `IBrokerGrpcTransport` (`SOLID`)**
   - **Location:** [`IBrokerConsumeStream.cs`](../src/ServiceBroker.Net.Client/Transport/IBrokerConsumeStream.cs#L8-L17) & [`IBrokerGrpcTransport.cs`](../src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs#L21-L27)
   - **Refactoring:** Keep `ReadEventsAsync` as the sole stream-reading method (moving any delivery-only helper to test stubs) and collapse the 2-arg/3-arg `OpenConsumeStreamAsync` overloads with `CancellationToken handshakeCancellationToken = default`.

6. **`DeliverySettlementRequest` is a 13-parameter flat union DTO (`CleanCode`)**
   - **Location:** [`DeliverySettlementRequest.cs`](../src/ServiceBroker.Net.Client/Transport/DeliverySettlementRequest.cs#L8-L21)
   - **Refactoring:** Add intent-revealing static factories (`Ack`, `DelayedRedelivery`, `DeadLetter`, `RequestFault`, `Discard`) or split ACK/NACK records so invalid combinations cannot be constructed.

7. **Null-forgiving `!` and unwrapped reflection errors in `AddServiceBrokerClient` formatter instantiation (`CleanCode`)**
   - **Location:** [`ServiceBrokerClientServiceCollectionExtensions.cs`](../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs#L34-L40)
   - **Refactoring:** Extract `CreateFormatter<TInterface>(Type? customType, Func<TInterface> defaultFactory)` translating `MissingMethodException`/`TargetInvocationException` into `ServiceBrokerConfigurationException`.

8. **`ServiceBrokerClientHostedService` directly `new`s runtime collaborators and retains unused state pass-throughs (`SOLID`)**
   - **Location:** [`ServiceBrokerClientHostedService.cs`](../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs#L49-L93)
   - **Refactoring:** Inject `ILoggerFactory` (or resolve collaborators via DI) so workers log under their own categories, and drop `GetEndpointState`/`GetEndpointStates` pass-throughs if tests migrate to `IEndpointStreamStateProvider`.

9. **Minor naming, duplication, and guard-clause inconsistencies (`Naming` | `CleanCode`)**
   - **Location:** [`RetryConfiguratorImpl.cs`](../src/ServiceBroker.Net.Client/Configuration/RetryConfiguratorImpl.cs#L5), [`DelayedRedeliveryConfiguratorImpl.cs`](../src/ServiceBroker.Net.Client/Configuration/DelayedRedeliveryConfiguratorImpl.cs#L5), [`GrpcSendEndpoint.cs`](../src/ServiceBroker.Net.Client/Runtime/GrpcSendEndpoint.cs#L14), [`ServiceBrokerClientDefaults.cs`](../src/ServiceBroker.Net.Client/ServiceBrokerClientDefaults.cs#L116), [`MessageDispatcher.cs`](../src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs#L51-L67), [`ClientRequestClient.cs`](../src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs#L196-L198), [`ClientConsumeContextOfT.cs`](../src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs#L25-L49)
   - **Refactoring:** Drop `*Impl` suffixes (`RetryConfigurator`, `DelayedRedeliveryConfigurator`, `ReceiveEndpointConfigurator`), rename `GrpcSendEndpoint` to `BrokerSendEndpoint`, add `ArgumentNullException.ThrowIfNull` guards on `MessageDispatcher` and `ClientConsumeContext<TMessage>`, and extract a shared `MatchesMessageType` helper (note `<EnablePackageValidation>true</EnablePackageValidation>` before changing public `ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes`).

---

## 2. `src/ServiceBroker.Net.Service` — `CHANGES_REQUESTED` (`0` Blocker, `5` Major, `6` Minor)

### High-Level Summary
`ServiceBroker.Net.Service` maintains strict solution-level boundaries (depends only on `Abstractions`, keeps Protobuf internal), cleanly isolates gRPC streaming behind `IConsumeDeliverySession` / `GrpcConsumeStreamSession`, separates metadata SQL into `Persistence/`, splits management into 5 focused services, eliminates `BrokerEngine` Service-Locator properties, and complies with `.NET 10` / `C# 14` standards (`RCS1060`, `IDE0130`/`IDE0161`, `[LoggerMessage]`, `[GeneratedRegex]`, `Lock`, `TimeProvider`). Five internal **Major** architecture/SOLID/complexity findings remain.

### Blocker
*None.*

### Major

1. **Circular internal namespace dependencies across `Configuration`, `Topology`, `Infrastructure`, `Broker`, and `Transport` (`Architecture`)**
   - **Location:** [`SqlServerTransportOptions.cs`](../src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs#L2-L21), [`TopologyOptions.cs`](../src/ServiceBroker.Net.Service/Configuration/TopologyOptions.cs#L1-L23), [`SqlServerTransportOptionsValidator.cs`](../src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptionsValidator.cs#L3-L73), [`ManagementOptionsValidator.cs`](../src/ServiceBroker.Net.Service/Configuration/ManagementOptionsValidator.cs#L4-L73), [`ConnectionPoolGuard.cs`](../src/ServiceBroker.Net.Service/Infrastructure/ConnectionPoolGuard.cs#L4-L61), [`SqlBrokerCatalogReader.cs`](../src/ServiceBroker.Net.Service/Infrastructure/SqlBrokerCatalogReader.cs#L6-L179), [`TopologyModel.cs`](../src/ServiceBroker.Net.Service/Topology/TopologyModel.cs#L3-L4), [`TopologyProvisioner.cs`](../src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs#L5-L6)
   - **Issue:** `Configuration` has bidirectional cycles with `Topology`, `Infrastructure`, and `Broker` and depends on `Transport` (`SqlServiceBrokerTransport.MaxReceiveBatchSize`), while `Infrastructure` ↔ `Topology` also forms a cycle via `SqlBrokerCatalogReader`.
   - **Refactoring:** Centralize shared defaults/bounds in `Configuration/ServiceBrokerServiceDefaults` (forwarding public constants if needed), move non-pool option bounds from `ConnectionPoolGuard` into `SqlServerTransportOptionsValidator`, and move `SqlBrokerCatalogReader` into `Persistence/` (or pass `DeadLetterServiceSuffix`).

2. **Leaky `Microsoft.Data.SqlClient` / `SqlBrokerTransactionContext.Wrap` coupling across `Broker/`, `Grpc/`, and `Management/` (`Architecture` | `SOLID`)**
   - **Location:** [`DialogPoolManager.cs`](../src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs#L2), [`MulticastPublishEndpoint.cs`](../src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs#L1), [`DelayedRetryWorker.cs`](../src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs#L1), [`InitiatorBusCleanerWorker.cs`](../src/ServiceBroker.Net.Service/Broker/InitiatorBusCleanerWorker.cs#L1), [`ReplyEndpointManager.cs`](../src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs#L3), [`EndpointReceiveWorker.cs`](../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs#L3), [`MessageSettlementProcessor.cs`](../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs#L1), [`SqlQueueReceiveLoop.cs`](../src/ServiceBroker.Net.Service/Broker/SqlQueueReceiveLoop.cs#L1), [`BrokerGrpcService.cs`](../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs#L4), [`ManagementApiEndpoints.cs`](../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs#L2), [`DeadLetterManagementService.cs`](../src/ServiceBroker.Net.Service/Management/DeadLetterManagementService.cs#L4-L306), [`DialogMaintenanceService.cs`](../src/ServiceBroker.Net.Service/Management/DialogMaintenanceService.cs#L3-L165)
   - **Issue:** Eight `Broker/` classes, `Grpc/BrokerGrpcService`, and `ManagementApiEndpoints` catch concrete `SqlException` directly (preventing deterministic mock-transport unit tests), while `DeadLetterManagementService` and `DialogMaintenanceService` bypass `IBrokerTransactionFactory` using `SqlBrokerTransactionContext.Wrap(...)` and raw `SqlCommand` queries inside `Management/`.
   - **Refactoring:** Add `Exception`-accepting classifiers (`IsTransient(Exception)`, `IsDeadlock(Exception)`, etc.) or translate at `Transport`/`Persistence` boundaries, remove `Microsoft.Data.SqlClient` from `Broker/`/`Grpc/`/`ManagementApiEndpoints`, inject `IBrokerTransactionFactory` into `DeadLetterManagementService`, and move management SQL queries into `Persistence/` stores.

3. **`EndpointReceiveCoordinator` manual composition, 14-member callback cycle, and missing read/write interfaces (`SOLID`)**
   - **Location:** [`EndpointReceiveCoordinator.cs`](../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs#L22-L106), [`IReceiveCoordinatorCallbacks.cs`](../src/ServiceBroker.Net.Service/Broker/IReceiveCoordinatorCallbacks.cs#L5-L34), [`EndpointReceiveWorker.cs`](../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs#L34-L67), [`MessageSettlementProcessor.cs`](../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs#L29-L62), [`BrokerGrpcService.cs`](../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs#L25-L35), [`ServiceBrokerHealthCheck.cs`](../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs#L36-L46), [`PipelineDiagnosticsService.cs`](../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs#L25-L36)
   - **Issue:** `EndpointReceiveCoordinator` accepts 13 constructor parameters—8 only to `new MessageSettlementProcessor` and `EndpointReceiveWorker`—and passes `this` via the 14-member `IReceiveCoordinatorCallbacks` cycle. Outer layers (`BrokerGrpcService`, `ServiceBrokerHealthCheck`, `PipelineDiagnosticsService`) depend on concrete `EndpointReceiveCoordinator` rather than narrow interfaces.
   - **Refactoring:** Extract `ReceivePipelineState` implementing read-only `IReceiveEndpointDiagnostics`, register `MessageSettlementProcessor` and `EndpointReceiveWorker` directly in DI, and expose `IEndpointReceiveCoordinator` for `BrokerGrpcService`.

4. **SRP and ISP violations in `ReplyEndpointManager`, `IDialogPool`, and `ConnectionPoolGuard` (`SOLID`)**
   - **Location:** [`ReplyEndpointManager.cs`](../src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs#L23-L553), [`IDialogPool.cs`](../src/ServiceBroker.Net.Service/Broker/IDialogPool.cs#L34-L39), [`DialogPoolManager.cs`](../src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs#L100-L129), [`ConnectionPoolGuard.cs`](../src/ServiceBroker.Net.Service/Infrastructure/ConnectionPoolGuard.cs#L27-L61), [`BrokerEngine.cs`](../src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs#L92)
   - **Issue:** `ReplyEndpointManager` (553 lines, 11 params) mixes reply topology lifecycle, request dispatch/correlation, and background reply receiving; `IDialogPool` forces `ReplyEndpointManager` to depend on it solely for `ResolveRoutingOptions`; `ConnectionPoolGuard` validates unrelated transport options and runs twice (without logger at startup, suppressing the 70% pool warning until `InitializeAsync`).
   - **Refactoring:** Extract `EndpointRoutingResolver`, split reply topology/listener from request dispatch, and restrict `ConnectionPoolGuard` to MARS + pool sizing invoked once with `ILogger` at startup.

5. **Long methods, deep nesting, and repeated boilerplate (`Complexity` | `CleanCode`)**
   - **Location:** [`ManagementApiEndpoints.cs`](../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs#L22-L260), [`PendingDelivery.cs`](../src/ServiceBroker.Net.Service/Broker/PendingDelivery.cs#L33-L116), [`EndpointReceiveWorker.cs`](../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs#L69-L523), [`PipelineDiagnosticsService.cs`](../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs#L58-L179), [`TopologyProvisioner.cs`](../src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs#L138-L265)
   - **Refactoring:** Add an `IEndpointFilter` on `/api/v1` in `ManagementApiEndpoints`, extract `TryGetRemainingLeaseOrExpire` in `PendingDelivery` (eliminating 3 duplicate lock blocks), and decompose long methods in `EndpointReceiveWorker`, `PipelineDiagnosticsService`, and `TopologyProvisioner`.

### Minor

1. **Obsolete 13-param generic indirection in `SqlQueueReceiveLoop.cs` (`L45–84`)** — collapse onto `IBrokerTransactionFactory` / `IBrokerConnectionSession` / `IBrokerTransactionContext`.
2. **506-line inline HTML/CSS/JS string + hardcoded JS enum ordinals in `MonitoringWebUiEndpoints.cs` (`L24–529`)** — move SPA asset to an `<EmbeddedResource>` file and serialize enums as strings.
3. **Manual DI lambdas and duplicate `AddOptions<T>()` calls in `ServiceBrokerServiceExtensions.cs` (`L37–115`)** — standardize on `IOptions<SqlServerTransportOptions>` across `Broker/` and chain `.ValidateOnStart()`.
4. **Helper duplication (`CleanCode`):** 4x `SqlError` loops in [`SqlTransientErrorDetector.cs`](../src/ServiceBroker.Net.Service/Infrastructure/SqlTransientErrorDetector.cs#L43-L151), 5x `EndConversationAsync` + `IsDialogStateError` catch blocks, `MulticastPublishEndpoint` slot-recovery loop (`L136–161`), duplicated fault truncation, duplicated redelivery-count parsing, duplicated worker startup guards, and dual Kestrel listener configuration in [`Program.cs`](../src/ServiceBroker.Net.Service/Program.cs#L22-L52).
5. **Dead code, unused `using`, duplicate constant & inline literals (`CleanCode`):** unused `using` in `DialogMaintenanceService.cs:10`, unused `DeliveredBrokerMessage.RetryAttempt`, unused `postCommitActions` param in `InitiatorBusCleanerWorker.cs:95`, duplicate `DefaultPoisonRollbackThreshold` (`ServiceBrokerServiceDefaults` vs `PoisonMessageGuard`), inline `100` (`ServiceBrokerHealthCheckOptions`), `+ 33` slice (`BrokerEngine`), `1000`/`3000` (`SqlServiceBrokerTransport`), `N'%\_dlq'` (`SqlBrokerCatalogReader`), and `"unknown"` vs `"(unknown)"`.
6. **Interface & HTTP payload consistency (`SOLID` | `CleanCode`):** collapse redundant non-optional overloads on `IDialogPool`, accept `ITopologyModel` where only read-only topology fields are needed, and unify RFC 7807 `ProblemDetails` vs ad-hoc `{ error = ... }` responses in `ManagementApiEndpoints`.
