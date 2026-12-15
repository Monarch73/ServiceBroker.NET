# Wave 1: Injectable `OutgoingMessagePipeline`, `RequestClientFactory` & Runtime Constructor Slimming

- **Execution Order:** Wave 1 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Client` **Major #1** (`OutgoingMessagePipeline` parameter/constructor bloat & `ClientRequestClient` creation duplication) plus tightly coupled **Minor #9** items (`GrpcSendEndpoint` → `BrokerSendEndpoint` rename, `MessageEnvelopeMatcher` extraction, runtime constructor guards).
- **Prerequisites:** Read [`README.md`](./README.md) and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Extract Small Single-Purpose Runtime Types (1 Type Per File, `RCS1060`)

Create these 6 files under `src/ServiceBroker.Net.Client/Runtime/` with LF endings and `namespace ServiceBroker.Net.Client.Runtime;`:

1. **`OutgoingDispatchKind.cs`**:
   - `internal enum OutgoingDispatchKind { Send, Publish }`
   - Replaces boolean control flag `isPublish` across `OutgoingMessagePipeline`.

2. **`OutgoingDispatchSpec.cs`**:
   - `internal readonly record struct OutgoingDispatchSpec(...)` carrying:
     - `OutgoingDispatchKind Kind`
     - `string OperationType`
     - `string? ExplicitDestination`
     - `string? DestinationService`
     - `string? MessageKind`
     - `bool StartProduceActivity`
     - `IServiceProvider? ActiveScopeProvider`
   - Include clean static factory helpers (zero heap allocation, returning value structs):
     - `Send(string endpointName, IServiceProvider? activeScopeProvider = null)`
     - `Publish(IServiceProvider? activeScopeProvider = null)`
     - `Response(string? destinationService, IServiceProvider activeScopeProvider)` (`StartProduceActivity = false`, `MessageKind = ServiceBrokerHeaders.MessageKinds.Response`)
     - `Request(string? destinationEndpoint, IServiceProvider? activeScopeProvider = null)` (`OperationType = ServiceBrokerDiagnostics.Operations.Request`, `MessageKind = ServiceBrokerHeaders.MessageKinds.Request`, `StartProduceActivity = true`)

3. **`PreparedOutgoingMessage.cs`**:
   - `internal readonly record struct PreparedOutgoingMessage(MessageEnvelope Envelope, ReadOnlyMemory<byte> EnvelopeBytes, RegisteredMessageType MessageType, SendContext Context);`
   - Replaces the 5-argument terminal callback tuple (`(envelope, bytes, reg, ctx, ct)` → `(prepared, state, ct)`).

4. **`MessageEnvelopeMatcher.cs`** (*Client Minor #9*):
   - `internal static class MessageEnvelopeMatcher` with:
     ```csharp
     public static bool MatchesMessageType(MessageEnvelope envelope, string expectedUrn)
     ```
   - Checks `ArgumentNullException.ThrowIfNull(envelope)` and `ArgumentException.ThrowIfNullOrWhiteSpace(expectedUrn)` (or `ArgumentNullException.ThrowIfNull`), returning:
     `string.Equals(envelope.MessageType, expectedUrn, StringComparison.Ordinal) || envelope.MessageTypes.Contains(expectedUrn, StringComparer.Ordinal)`.
   - Reused by `ClientRequestClient<TRequest>` in Wave 1 and `MessageDispatcher` in Wave 2.

5. **`RequestClientFactory.cs`**:
   - `internal sealed class RequestClientFactory`:
     - Injects singletons: `(IBrokerGrpcTransport transport, OutgoingMessagePipeline pipeline, ClientConfigurationSnapshot config, MessageTypeRegistry registry, IMessageSerializer serializer, MessageUpcasterPipeline? upcasterPipeline = null)` with `ArgumentNullException.ThrowIfNull` guards on all 5 non-nullable dependencies.
     - Single creation method:
       ```csharp
       public IRequestClient<TRequest> Create<TRequest>(
           string? destinationEndpoint = null,
           TimeSpan? timeout = null,
           ConsumeContextAccessor? ambientConsumeAccessor = null,
           IServiceProvider? activeScopeProvider = null)
           where TRequest : class
       ```
     - Resolves `_config.RequestClients.TryGetValue(typeof(TRequest), out RequestClientRegistration? registration)` once, computes `string? effectiveEndpoint = destinationEndpoint ?? registration?.DestinationEndpoint` and `TimeSpan effectiveDefaultTimeout = timeout ?? registration?.DefaultTimeout ?? _config.Options.DefaultRequestTimeout`, and returns `new ClientRequestClient<TRequest>(effectiveEndpoint, effectiveDefaultTimeout, _transport, _pipeline, _registry, _serializer, ambientConsumeAccessor, _upcasterPipeline, activeScopeProvider)`.

6. **`BrokerSendEndpoint.cs`** (*Client Minor #9 — replaces and deletes [`GrpcSendEndpoint.cs`](../../../src/ServiceBroker.Net.Client/Runtime/GrpcSendEndpoint.cs)*):
   - `internal sealed class BrokerSendEndpoint : ISendEndpoint` with 4 constructor parameters `(string endpointName, IBrokerGrpcTransport transport, OutgoingMessagePipeline pipeline, IServiceProvider? activeScopeProvider = null)` and `ArgumentException.ThrowIfNullOrWhiteSpace(endpointName)` / `ArgumentNullException.ThrowIfNull` guards.
   - `SendAsync` delegates through `_pipeline.ExecuteSingleAsync(message, sendContext, OutgoingDispatchSpec.Send(_endpointName, _activeScopeProvider), (_transport, _endpointName), static async (prepared, state, ct) => ..., cancellationToken)` using `static` delegates + tuple state (zero extra closure allocation).
   - `SendBatchAsync` delegates through `_pipeline.ExecuteBatchAsync(..., OutgoingDispatchKind.Send, ServiceBrokerDiagnostics.Operations.Send, _endpointName, _activeScopeProvider, (_transport, _endpointName), static async (outgoing, _, state, ct) => ..., cancellationToken)`.
   - **Delete** `src/ServiceBroker.Net.Client/Runtime/GrpcSendEndpoint.cs` once `OutgoingMessageDispatcher` switches to `BrokerSendEndpoint`.

---

## Step 2: Convert `OutgoingMessagePipeline` to Injectable Singleton Service

Refactor [`src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs`](../../../src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs):

1. Remove `static` modifier → `internal sealed class OutgoingMessagePipeline`:
   ```csharp
   public OutgoingMessagePipeline(
       IServiceScopeFactory scopeFactory,
       ClientConfigurationSnapshot config,
       MessageTypeRegistry registry,
       IMessageSerializer serializer,
       TimeProvider? timeProvider = null)
   ```
   - Guard `_scopeFactory`, `_config`, `_registry`, `_serializer` with `ArgumentNullException.ThrowIfNull`; set `_timeProvider = timeProvider ?? TimeProvider.System`.
2. **Eliminate duplicated `EnterScope` (`L222–231`):** Both single and batch paths call `FilterExecutionScope.Enter(spec.ActiveScopeProvider, _scopeFactory)` directly.
3. **Expose clean, typed dispatch methods (no 13–16 parameter lists, no boolean `isPublish` / `startProduceActivity` arg flags at call sites):**
   - `public static void ApplyAmbientCorrelation(SendContext target, ConsumeContext? ambient)` (unchanged signature).
   - `public Task ExecuteSingleAsync<TMessage, TState>(TMessage message, SendContext sendContext, in OutgoingDispatchSpec spec, TState state, Func<PreparedOutgoingMessage, TState, CancellationToken, Task> dispatchTerminal, CancellationToken cancellationToken) where TMessage : class`
   - `public async Task<TResult> ExecuteSingleWithResultAsync<TMessage, TState, TResult>(TMessage message, SendContext sendContext, OutgoingDispatchSpec spec, TState state, Func<PreparedOutgoingMessage, TState, CancellationToken, Task<TResult>> dispatchTerminal, string shortCircuitErrorMessage, CancellationToken cancellationToken) where TMessage : class`
     - Shares the core filter + Activity + `EnvelopeFactory.Create` + serialize + `RecordException` execution path via one private helper (`ExecuteSingleCoreAsync<TMessage>`).
     - Tracks `executed` inside the pipeline and throws `new InvalidOperationException(shortCircuitErrorMessage)` when a filter short-circuits without invoking the terminal (`ClientDuplicationAndConstantsUnitTests.cs:418-432`), completely eliminating caller-side mutable `rawResponse` capture.
   - `public async Task ExecuteBatchAsync<TMessage, TState>(IEnumerable<TMessage> messages, Func<TMessage, SendContext> createContext, OutgoingDispatchKind kind, string operationType, string endpointName, IServiceProvider? activeScopeProvider, TState state, Func<IReadOnlyList<OutgoingTransportMessage>, IReadOnlyList<string>, TState, CancellationToken, Task> sendBatchTransportAsync, CancellationToken cancellationToken) where TMessage : class`
     - Preserves exact lazy initialization on the first enumerated item so empty batches create zero scopes, zero `typeof(object)` registrations, zero `Activity` instances, and zero transport calls.
     - Preserves `MaxBatchPayloadBytes` enforcement, `MessagingMessageBodySize` / `MessagingBatchMessageCount` tags, and `RecordException(batchActivity, ex)`.

---

## Step 3: Slim Consumers & Register Singletons in DI

1. **[`OutgoingMessageDispatcher.cs`](../../../src/ServiceBroker.Net.Client/Runtime/OutgoingMessageDispatcher.cs):**
   - Constructor shrinks from 6 → **2 dependencies**: `(IBrokerGrpcTransport transport, OutgoingMessagePipeline pipeline)` (with null guards).
   - `GetSendEndpointAsync` returns `new BrokerSendEndpoint(endpointName, _transport, _pipeline, activeScopeProvider)`.
   - `PublishAsync` & `PublishBatchAsync` call `_pipeline.ExecuteSingleAsync` / `_pipeline.ExecuteBatchAsync` using `static` delegates + `_transport` state, recording `ServiceBrokerMetrics.RecordMessagePublished` only after `transport.*Async` succeeds.
   - Retain all `IScopedClientDispatcher` method signatures (`GetSendEndpointAsync`, `PublishAsync`, `PublishBatchAsync`).
2. **[`ClientBus.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ClientBus.cs):**
   - Constructor shrinks from 8 → **2 dependencies**: `(IScopedClientDispatcher dispatcher, RequestClientFactory requestClientFactory)` (with null guards).
   - `CreateRequestClient<TRequest>` delegates in 1 line to `_requestClientFactory.Create<TRequest>(destinationEndpoint, timeout)`.
   - Keep `IBus` registration concrete (`AddSingleton<IBus, ClientBus>()`) for Scrutor decoration compatibility.
3. **[`ScopedRequestClient.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ScopedRequestClient.cs):**
   - Constructor shrinks from 9 → **3 dependencies**: `(IServiceProvider scopedProvider, ConsumeContextAccessor accessor, RequestClientFactory requestClientFactory)` (with null guards).
   - Initializes `_inner` directly via `requestClientFactory.Create<TRequest>(ambientConsumeAccessor: accessor, activeScopeProvider: scopedProvider)` — removes private `CreateInner` duplication completely.
4. **[`ClientRequestClient.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs):**
   - Drops `scopeFactory`, `timeProvider`, and `config` dependencies; constructor accepts `(string? destinationEndpoint, TimeSpan defaultTimeout, IBrokerGrpcTransport transport, OutgoingMessagePipeline pipeline, MessageTypeRegistry registry, IMessageSerializer serializer, ConsumeContextAccessor? ambientConsumeAccessor = null, MessageUpcasterPipeline? upcasterPipeline = null, IServiceProvider? activeScopeProvider = null)` with null guards on required singletons.
   - `ExecuteRequestAsync` uses `TimeSpan effectiveTimeout = timeoutOverride ?? _defaultTimeout;` (preserving the exact `effectiveTimeout <= TimeSpan.Zero` `ServiceBrokerConfigurationException`), then awaits `_pipeline.ExecuteSingleWithResultAsync(...)` with a **`static`** terminal lambda and tuple state `(_transport, _destinationEndpoint, effectiveTimeout)`, throwing `"Request send filter short-circuited without executing the request transport."` on filter short-circuit.
   - Replaces private `MatchesMessageType` (`L196–198`) with `MessageEnvelopeMatcher.MatchesMessageType`.
5. **[`BufferedSendEndpoint.cs`](../../../src/ServiceBroker.Net.Client/Runtime/BufferedSendEndpoint.cs):**
   - Constructor shrinks from 8 → **5 parameters**: `(string endpointName, ConsumeContext incomingContext, IServiceProvider scopedProvider, OutgoingMessagePipeline pipeline, AtomicOutgoingBuffer outgoingBuffer)` (with null/whitespace guards).
6. **[`ClientConsumeContextOfT.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs):**
   - Constructor shrinks from 11 → **8 parameters**: replaces `(config, registry, serializer, timeProvider)` with `OutgoingMessagePipeline pipeline` (reducing instance size by 24 bytes per delivered message) and adds `ArgumentNullException.ThrowIfNull` guards for `message`, `envelope`, `brokerInfo`, `scopedProvider`, `pipeline`, and `outgoingBuffer`.
   - `GetSendEndpointAsync` constructs `new BrokerSendEndpoint(...)`? No — constructs `new BufferedSendEndpoint(endpointName, this, _scopedProvider, _pipeline, _outgoingBuffer)`.
   - `PublishInternalAsync` uses `OutgoingDispatchSpec.Publish(_scopedProvider)`; `RespondInternalAsync` uses `OutgoingDispatchSpec.Response(ResponseService, _scopedProvider)` (`StartProduceActivity = false`).
7. **[`MessageDispatcher.cs`](../../../src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs):**
   - Add optional trailing parameter `OutgoingMessagePipeline? outgoingPipeline = null` on `MessageDispatcher`'s constructor; when `null`, construct `new OutgoingMessagePipeline(scopeFactory, config, registry, serializer, _timeProvider)` so DI injects the singleton `_outgoingPipeline` automatically while all 5 existing `new MessageDispatcher(...)` unit test instantiations continue passing with custom serializers/`TimeProvider`s untouched.
   - Pass `_outgoingPipeline` to `new ClientConsumeContext<TMessage>(...)` (`L386`).
8. **[`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs):**
   - Register before `IScopedClientDispatcher` / `ClientBus` / `MessageDispatcher`:
     ```csharp
     services.TryAddSingleton<OutgoingMessagePipeline>();
     services.TryAddSingleton<RequestClientFactory>();
     ```

---

## Step 4: Tests & Wave 1 Verification Gate

1. Update the 5 direct `new ClientConsumeContext<T>(...)` instantiations in tests to pass `OutgoingMessagePipeline`:
   - [`ClientAndProtocolMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientAndProtocolMajorUnitTests.cs#L307) (`L307`)
   - [`ClientDuplicationAndConstantsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientDuplicationAndConstantsUnitTests.cs#L146) (`L146`, `L334`)
   - [`Review2ClientFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review2ClientFixesUnitTests.cs#L458) (`L458`, `L495`)
2. Create `src/ServiceBroker.Net.Tests/Unit/ClientPipelineAndDispatcherRefactorUnitTests.cs` (`[TestClass]`, `[TestCategory(TestCategories.Unit)]`) covering:
   - `OutgoingMessagePipeline`: `ExecuteSingleAsync` filter + Producer `Activity` + `traceparent` + body size tag, `StartProduceActivity = false` suppresses Producer `Activity`, `ExecuteSingleWithResultAsync` returns value directly without capture AND throws exact `InvalidOperationException` on filter short-circuit, `ExecuteBatchAsync` on empty sequence skips scope/registry/Activity/transport.
   - `RequestClientFactory`: merges registration defaults vs explicit endpoint/timeout overrides, respects `Options.DefaultRequestTimeout` fallback, rejects null dependencies.
   - `MessageEnvelopeMatcher`: matches `envelope.MessageType` (primary) and `envelope.MessageTypes` (polymorphic), ordinal sensitivity, null/whitespace guards.
   - Runtime constructor guards (`BrokerSendEndpoint`, `BufferedSendEndpoint`, `ClientConsumeContext<T>`, `ClientRequestClient<T>`, `ClientBus`, `ScopedRequestClient<T>`, `OutgoingMessageDispatcher`).
   - Reflection architecture guards: `ClientBus` declares 2 ctor parameters (`IScopedClientDispatcher`, `RequestClientFactory`), `ScopedRequestClient<>` declares 3 ctor parameters (`IServiceProvider`, `ConsumeContextAccessor`, `RequestClientFactory`), and DI `IBus` service descriptor preserves concrete `ImplementationType` (`ClientBus`).
3. Run Wave 1 deterministic gate (retrying MSBuild/testhost commands with `BypassSandbox: true` if Windows sandbox blocks named pipes or test host):
   - `dotnet --version` (starts with `10.`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --no-build -o obj/pack-check` and `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --no-build -o obj/pack-check` (then delete `obj/pack-check`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
