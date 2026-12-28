# Wave 3 — Client Fluent Binding API, Outbox/Saga Compatibility & `ITestHarness` Parity

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`)
- **Primary Acceptance Criteria:** `AC-11`, `AC-12`

---

## 1. Goal

Deliver the fluent subscription binding API on `ServiceBroker.Net.Client` (`BindRoutingKey<TMessage>`, `BindHeaders<TMessage>`, `Bind<TMessage>`), propagate `RoutingKey` through every client/outbox/saga/scheduler pipeline path, and achieve 100% zero-Docker parity inside `ServiceBroker.Net.Testing` (`ITestHarness`) using the shared `SubscriptionRouteMatcher`.

---

## 2. Files to Create / Modify

### 2.1 `ServiceBroker.Net.Client` (Respect layered DAG + `RCS1060`)
1. **Create `src/ServiceBroker.Net.Client/Configuration/ISubscriptionBindingConfigurator.cs`:**
   - Public fluent interface: `WithRoutingKey(string pattern)`, `WithHeader(string key, string value)`, `WithHeaders(IEnumerable<KeyValuePair<string, string>> headers, HeaderMatchMode matchMode = HeaderMatchMode.All)`, `WithHeaderMatchMode(HeaderMatchMode matchMode)`.
2. **Create `src/ServiceBroker.Net.Client/Configuration/SubscriptionBindingConfigurator.cs`:**
   - Internal builder validating inputs immediately (rejecting blank patterns/keys, duplicate conflicting keys, invalid `HeaderMatchMode`) and requiring at least one routing key pattern or header filter on `Build(Type messageType, string messageTypeUrn)`.
3. **Create `src/ServiceBroker.Net.Client/Configuration/PendingSubscriptionBinding.cs`:**
   - Internal record capturing `(Type MessageType, string? RoutingKeyPattern, IReadOnlyDictionary<string, string>? HeaderFilters, HeaderMatchMode HeaderMatchMode)` prior to URN compilation in `ServiceBrokerClientConfigurator`.
4. **Modify `src/ServiceBroker.Net.Client/Configuration/IReceiveEndpointConfigurator.cs` & `ReceiveEndpointConfigurator.cs`:**
   - Add `BindRoutingKey<TMessage>(string pattern)`, `BindHeaders<TMessage>(IEnumerable<KeyValuePair<string, string>> requiredHeaders, HeaderMatchMode matchMode = HeaderMatchMode.All)`, and `Bind<TMessage>(Action<ISubscriptionBindingConfigurator> configure)`.
   - Preserve `_subscriptionBindings` across `Clone(...)` and `ApplyExplicitOverridesTo(...)` so bindings work seamlessly in `ReceiveEndpoint`, `TemporaryEndpoint`, and `ConsumerDefinition<TConsumer>`.
5. **Modify `src/ServiceBroker.Net.Client/Configuration/ClientEndpointRegistration.cs` & `ServiceBrokerClientConfigurator.cs` & `ClientConfigurationValidator.cs`:**
   - Add `IReadOnlyList<SubscriptionBinding> SubscriptionBindings` (default `[]`) on `ClientEndpointRegistration`.
   - During `CompileEndpointRegistration`:
     - Validate every `PendingSubscriptionBinding.MessageType` corresponds to a consumed message type on that endpoint (fail fast with `ServiceBrokerConfigurationException` otherwise).
     - Compile explicit `SubscriptionBinding`s deduplicated by `(MessageTypeUrn, BindingKey)`.
     - For any consumed `MessageTypeUrn` with NO explicit binding declared, emit `SubscriptionBinding.CreateUnfiltered(urn)`; for any URN WITH explicit binding(s), do **NOT** emit an unfiltered catch-all binding!
   - Update `StartupRecurringScheduleDefinition` & `ClientConfigurationValidator.ValidateRecurringSchedule` to validate and preserve optional `RoutingKey`.
6. **Modify `src/ServiceBroker.Net.Client/Transport/OutgoingTransportMessage.cs` & `GrpcProtoMapper.cs`:**
   - Add trailing defaulted `string? RoutingKey = null` on `OutgoingTransportMessage`.
   - In `GrpcProtoMapper.ToProtoOutgoing`: set `RoutingKey = message.RoutingKey ?? string.Empty`.
   - In `GrpcProtoMapper.ToRegisterEndpointRequest`: populate `request.SubscriptionBindings` from `endpoint.SubscriptionBindings` (mapping `HeaderMatchMode.All` -> `HeaderMatchModeProto.All`, `Any` -> `Any`) alongside `SubscribedMessageTypes` (distinct URNs for backward compatibility).
7. **Modify `src/ServiceBroker.Net.Client/Runtime/EnvelopeFactory.cs`, `OutgoingMessagePipeline.cs`, `ClientTransportScheduleHelper.cs`, `RecurringMessageScheduler.cs`:**
   - In `EnvelopeFactory.Create`: validate `context.RoutingKey` via `RoutingKeyValidator.ValidateOptionalRoutingKey`, set `envelope.RoutingKey = routingKey`, and set `headers[ServiceBrokerHeaders.RoutingKey] = routingKey` when non-null.
   - In `OutgoingMessagePipeline`: copy `destination.RoutingKey = source.RoutingKey;` inside `CopyContextMetadata`; set `activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey, routingKey)` when present; pass `sendContext.RoutingKey` into `OutgoingTransportMessage`.
   - In `ClientTransportScheduleHelper`: pass `prepared.Envelope.RoutingKey` into `OutgoingTransportMessage`.
   - In `RecurringMessageScheduler`: validate `options.RoutingKey`, stamp `templateEnvelope.RoutingKey` and `headers[ServiceBrokerHeaders.RoutingKey]`, and pass into `OutgoingTransportMessage`.
   - Check `ClientConsumeContext` buffered downstream publishes (ensure `OutgoingTransportMessage` carries `RoutingKey` into `DeliveryAck.downstream_publishes`).

### 2.2 `ServiceBroker.Net.Testing` (`ITestHarness` Full Parity)
8. **Modify `src/ServiceBroker.Net.Testing/TestHarnessOptions.cs`:**
   - Add `public string? AlternateEndpoint { get; set; }`.
   - Add `public IDictionary<string, string> AlternateEndpointsByMessageType { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);`.
9. **Modify `src/ServiceBroker.Net.Testing/Transport/InMemoryEndpointQueue.cs`:**
   - Store `List<SubscriptionBinding> _subscriptionBindings` populated from `endpoint.SubscriptionBindings` (falling back to unfiltered bindings from `endpoint.ConsumerBindings` if empty).
   - Add `MatchesAnyBinding(IReadOnlyList<string> messageTypes, string? routingKey, IReadOnlyDictionary<string, string>? headers)` evaluating `SubscriptionRouteMatcher.IsMatch` across matching URNs (returns `true` on first matching binding -> automatic deduplication!).
10. **Modify `src/ServiceBroker.Net.Testing/Transport/InMemoryBrokerState.cs`:**
    - Validate `options.AlternateEndpoint` and `options.AlternateEndpointsByMessageType` in constructor (reject invalid slugs / `tmp-*` / invalid URNs).
    - In `EnqueuePublishedMessage`:
      - Resolve `effectiveRoutingKey = SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(message.RoutingKey, envelope)` and `envelope?.Headers`.
      - Match queues via `queue.MatchesAnyBinding(messageTypes, effectiveRoutingKey, envelope?.Headers)`.
      - When `matchedQueues.Count == 0`, resolve alternate endpoint (per-URN in `messageTypes` order -> global), enforce `sb-alternate-reason` loop guard, enrich envelope with `sb-alternate-reason = "no-matching-subscribers"` + `sb-alternate-endpoint` (preserving `RoutingKey` and `sb-routing-key`), re-serialize & validate size, notify `_observer.OnPublished(message, envelope, subscriberCount: 0, fromConsumerAck)`, and enqueue onto the alternate endpoint's queue!
    - In `ResolveRequestEndpoint`: pass `effectiveRoutingKey` and `envelope?.Headers` to `queue.MatchesAnyBinding(...)`.

---

## 3. Unit Tests (Wave 3)

1. **Create `src/ServiceBroker.Net.Tests/Unit/ClientSubscriptionBindingConfigTests.cs`:**
   - `BindRoutingKey`, `BindHeaders` (`All`/`Any`), combined `Bind`, multiple bindings on same URN, suppression of implicit catch-all when filtered binding exists, fail-fast on unbound/unconsumed message type, `ConsumerDefinition<T>` + `TemporaryEndpoint` propagation, invalid pattern/header rejection, `GrpcProtoMapper` round-trip (`subscription_bindings` + `OutgoingMessage.routing_key`).
2. **Create `src/ServiceBroker.Net.Tests/Unit/TestHarnessRoutingAndAlternateTests.cs`:**
   - Topic wildcard fan-out across 3 endpoints (`orders.eu.*`, `orders.#`, unfiltered) with `ctx.RoutingKey = "orders.eu.created"`.
   - Overlapping bindings on same endpoint deliver strictly **1** copy.
   - Header routing (`All` vs `Any`) and combined topic + header (AND) binding.
   - `ConsumeContext.RoutingKey` C# 14 extension property returns exact routing key in consumer.
   - Unroutable publish routes to global `AlternateEndpoint` and per-URN `AlternateEndpointsByMessageType` with `sb-alternate-reason` and `sb-alternate-endpoint`; republishing from alternate consumer triggers loop prevention (no infinite loop).
   - Scheduled (`IMessageScheduler`), Recurring (`IRecurringMessageScheduler`), and downstream `ConsumeContext.PublishAsync` (`DeliveryAck`) all preserve `RoutingKey` and match topic/header bindings.
   - Transactional Outbox (`ServiceBroker.Net.EntityFrameworkCore` SQLite in-memory) and Saga (`ServiceBroker.Net.Sagas`) publish with `RoutingKey` and deliver cleanly to wildcard-bound consumers!

---

## 4. Verification Gate (Wave 3)
```powershell
dotnet format ServiceBroker.Net.slnx --verify-no-changes
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit
dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests --configuration Release --no-build --filter TestCategory=Unit
```
