# Wave 3 — Atomic `Fault<T>` Publishing (`protos`, `Client`, `Service` & `Testing`)

## Goal

Implement end-to-end atomic `Fault<T>` publishing on terminal `NACK_ACTION_DEAD_LETTER` failures across `broker.proto`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, and `ServiceBroker.Net.Testing` — including `PublishFaults` config precedence, 5-layer `Fault<Fault<T>>` loop prevention, secret-scrubbed exception chains, polymorphic `Fault<TBase>` projection, Layer 1 pre-savepoint validation, Layer 2 Feature #04 ACL integration (`ImplicitFaultPublishForConsumers`), and full `ITestHarness` parity.

---

## Files to Create (3)

### 1. `src/ServiceBroker.Net.Client/Runtime/FaultEventFactory.cs`
`Singleton` helper building sanitized, trace-linked `Fault<TMessage>` outgoing publish payloads:
- Enforces client-side fault-of-fault suppression (layers 2–4):
  - CLR type check: `DefaultMessageTypeNameFormatter.IsFaultMessageType(payloadType)`.
  - Wire URN check: `DefaultMessageTypeNameFormatter.IsFaultUrn(...)` on `envelope.MessageType` and any entry in `envelope.MessageTypes`.
  - Wire header check: `envelope.Headers` contains `sb-message-kind == "fault"`.
  - Logs `ClientLogEventIds.FaultOfFaultSuppressed` (`EventId 6003`, `Debug`) and returns `null`.
- Builds `Fault<TMessage>` with:
  - `FaultId = Guid.NewGuid()`, `FaultedMessageId = envelope.MessageId`, `Timestamp = timeProvider.GetUtcNow()`.
  - `FaultedMessageTypes = envelope.MessageTypes` (preserving full polymorphic hierarchy).
  - `Exceptions`: flattened chain traversing `InnerException` and `AggregateException.InnerExceptions` up to depth `16`; `Message` scrubbed via `SensitiveDataRedactor.ScrubSecrets` and truncated to `2048` chars; `StackTrace` populated **only** when `ServiceBrokerClientOptions.IncludeStackTraceInDeadLetters == true` (and scrubbed).
  - `Host = new FaultHostInfo(Environment.MachineName, options.ApplicationName, clientInstanceId, endpointName)`.
  - `Message = payload`.
- Copies correlation/causation/conversation/partition-key/W3C `traceparent` metadata and sets headers `sb-original-message-id`, `sb-original-endpoint`, and `sb-message-kind = "fault"`.
- Derives the fault URN hierarchy via `MessageTypeRegistry` (`[urn:fault:<concrete>, ..., urn:message:servicebroker.net:fault:v1]`).
- Invokes `BrokerObserverHub` `PrePublishAsync` / `PostPublishAsync` / `PublishFaultAsync` around fault serialization.
- Catches `MessageTooLargeException` and `MessageSerializationException`: logs `ClientLogEventIds.FaultEventBuildFailed` (`EventId 6002`), fires `IPublishObserver.PublishFaultAsync`, and returns `null` so the original message still dead-letters cleanly without poison-looping.

### 2. `src/ServiceBroker.Net.Tests/Unit/FaultEventPublishingUnitTests.cs`
Deterministic unit tests covering:
- `PublishFaults` defaults to `false` (zero fault events emitted).
- Full precedence matrix: `Global Defaults < ConsumerDefinition<T>.PublishFaults < Explicit ReceiveEndpoint.PublishFaults` (including explicit `false` opting out when global is `true`, and `ReceiveEndpoint` setting `ConcurrencyLimit` without clobbering `ConsumerDefinition<T>.PublishFaults`).
- `IConsumer<Fault<SubmitOrder>>`, catch-all `IConsumer<Fault>`, and polymorphic `IConsumer<Fault<IOrderEvent>>` receive fault events in `InMemoryTestHarness`.
- `await harness.Published.AnyAsync<Fault<SubmitOrder>>()` and `await harness.Published.AnyAsync<Fault>()` succeed.
- 5-layer `Fault<Fault<T>>` suppression (CLR type, URN, `sb-message-kind="fault"` header).
- `StackTrace` is `null` by default and populated & secret-scrubbed when `IncludeStackTraceInDeadLetters = true`; `Message` scrubbed and capped at `2048` chars; `AggregateException` & `InnerException` flattened up to depth `16`.
- Non-emission for deserialization failures, expired messages, unhandled messages, RPC `RequestFault`, and host shutdown cancellation.
- `MessageTooLargeException` / serialization failure logs `EventId 6002`, fires `IPublishObserver.PublishFaultAsync`, and still dead-letters cleanly.
- Header propagation (`sb-original-message-id`, `sb-original-endpoint`, `sb-message-kind="fault"`, `CorrelationId`, `CausationId`, `ConversationId`, `PartitionKey`, `traceparent`).

### 3. `src/ServiceBroker.Net.Tests/Unit/ServiceFaultPublishSettlementUnitTests.cs`
Deterministic unit tests for `MessageSettlementProcessor` and `EndpointAclEvaluator`:
- Atomic DLQ + `_dispatcher.PublishOnTransactionAsync` invoked on the same `IBrokerTransactionContext`; emits `EventId 3004` and records `servicebroker.faults.published`.
- Layer 1 pre-savepoint rejections (`EventId 3005`, zero DLQ write / zero publish):
  - non-fault URN spoofing,
  - fault URN derived from a different unrelated message type,
  - missing `sb-message-kind="fault"` header,
  - `parsedEnvelope == null` (unparseable delivery),
  - fault-of-fault (`parsedEnvelope` is itself a fault),
  - item size > `MaxMessageSizeBytes` or aggregate size > `MaxBatchPayloadBytes`.
- Layer 2 ACL matrix:
  - `ImplicitFaultPublishForConsumers = true` + `AllowConsume` only -> **allowed**.
  - `ImplicitFaultPublishForConsumers = true` + missing `AllowConsume` -> **denied** (`BrokerAuthorizationException`, clean rollback with `suppressPoisonRecording = true`, zero poison strike).
  - `ImplicitFaultPublishForConsumers = false` + `AllowConsume` only -> **denied**.
  - `ImplicitFaultPublishForConsumers = false` + `AllowConsume` + `AllowPublish` (`urn:fault:*` + `urn:message:servicebroker.net:fault:v1`) -> **allowed**.

---

## Files to Modify (23)

### Protocol (1)
1. [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto)
   - Add `repeated OutgoingMessage fault_publishes = 11;` to `DeliveryNack`.

### `ServiceBroker.Net.Client` (14)
2. [`src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptions.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptions.cs)
   - Add `public bool PublishFaults { get; set; }` (default `false`).
3. [`src/ServiceBroker.Net.Client/Configuration/IReceiveEndpointConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/IReceiveEndpointConfigurator.cs)
   - Add `bool? PublishFaults { get; set; }`.
4. [`src/ServiceBroker.Net.Client/Configuration/ReceiveEndpointConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ReceiveEndpointConfigurator.cs)
   - Implement `PublishFaults` tracked by `ExplicitPropertyFlags.PublishFaults`.
5. [`src/ServiceBroker.Net.Client/Configuration/IConsumerDefinition.cs`](../../../src/ServiceBroker.Net.Client/Configuration/IConsumerDefinition.cs)
   - Add `bool? PublishFaults { get; }`.
6. [`src/ServiceBroker.Net.Client/Configuration/ConsumerDefinition.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ConsumerDefinition.cs)
   - Add `public bool? PublishFaults { get; protected set; }`.
7. [`src/ServiceBroker.Net.Client/Configuration/ClientEndpointRegistration.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ClientEndpointRegistration.cs)
   - Add `bool PublishFaults = false`.
8. [`src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs)
   - Apply `ConsumerDefinition<T>.PublishFaults` only when `ExplicitPropertyFlags.PublishFaults` is not set; compile `ep.PublishFaults ?? options.PublishFaults`.
9. [`src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs)
   - Register `FaultEventFactory` as `Singleton`.
10. [`src/ServiceBroker.Net.Client/Transport/DeliverySettlementRequest.cs`](../../../src/ServiceBroker.Net.Client/Transport/DeliverySettlementRequest.cs)
    - Add `IReadOnlyList<OutgoingMessagePayload>? FaultPublishes = null`.
11. [`src/ServiceBroker.Net.Client/Transport/GrpcProtoMapper.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcProtoMapper.cs)
    - Map `FaultPublishes` onto `DeliveryNack.FaultPublishes`.
12. [`src/ServiceBroker.Net.Client/Runtime/PolymorphicPayloadDeserializer.cs`](../../../src/ServiceBroker.Net.Client/Runtime/PolymorphicPayloadDeserializer.cs)
    - Support projecting `Fault<TConcrete>` into `Fault<TBase>` when concrete `TConcrete` is registered in `MessageTypeRegistry`.
13. [`src/ServiceBroker.Net.Client/Runtime/DeliverySettlementFactory.cs`](../../../src/ServiceBroker.Net.Client/Runtime/DeliverySettlementFactory.cs)
    - Accept optional `IReadOnlyList<OutgoingMessagePayload>? faultPublishes = null` on `DeadLetter(...)`.
14. [`src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs`](../../../src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs)
    - Retain deserialized payload object + CLR type during consumer execution. On terminal `DeadLetter` when `endpoint.PublishFaults` is enabled (and NOT deserialization/expired/unhandled/RPC-fault/shutdown), invoke `FaultEventFactory` and pass `faultPublishes` to `DeliverySettlementFactory.DeadLetter(...)`.
15. [`src/ServiceBroker.Net.Client/Runtime/DeliveryExecutionCoordinator.cs`](../../../src/ServiceBroker.Net.Client/Runtime/DeliveryExecutionCoordinator.cs)
    - Log `ClientLogEventIds.FaultEventPublished` (`EventId 6001`) and call `ServiceBrokerMetrics.RecordFaultPublished(endpointName, "client", count)` when a `DeadLetter` settlement carries `FaultPublishes`.

### `ServiceBroker.Net.Service` (8)
16. [`src/ServiceBroker.Net.Service/Configuration/GrpcSecurityOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/GrpcSecurityOptions.cs)
    - Add `public bool ImplicitFaultPublishForConsumers { get; set; } = true;` with XML doc.
17. [`src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs)
    - Add `FaultEventPublished = 3004` and `FaultPublishValidationRejected = 3005`.
18. [`src/ServiceBroker.Net.Service/Security/IBrokerAuthorizer.cs`](../../../src/ServiceBroker.Net.Service/Security/IBrokerAuthorizer.cs)
    - Add `void AuthorizeFaultPublish(BrokerPrincipal principal, string endpointName, IReadOnlyList<string> faultMessageTypes);`.
19. [`src/ServiceBroker.Net.Service/Security/BrokerAuthorizer.cs`](../../../src/ServiceBroker.Net.Service/Security/BrokerAuthorizer.cs)
    - Implement `AuthorizeFaultPublish` delegating to `IEndpointAclEvaluator` and emitting audit log/metric on denial.
20. [`src/ServiceBroker.Net.Service/Security/IEndpointAclEvaluator.cs`](../../../src/ServiceBroker.Net.Service/Security/IEndpointAclEvaluator.cs) & [`EndpointAclEvaluator.cs`](../../../src/ServiceBroker.Net.Service/Security/EndpointAclEvaluator.cs)
    - Implement `EvaluateFaultPublish(BrokerPrincipal principal, string endpointName, IReadOnlyList<string> faultMessageTypes)`:
      - When `GrpcSecurityOptions.ImplicitFaultPublishForConsumers == true`: evaluate `AllowConsume` on `endpointName`.
      - When `false`: require `AllowPublish` on every URN in `faultMessageTypes`.
21. [`src/ServiceBroker.Net.Service/Broker/DeliveryNackPayload.cs`](../../../src/ServiceBroker.Net.Service/Broker/DeliveryNackPayload.cs)
    - Add `IReadOnlyList<DownstreamPublishItem>? FaultPublishes = null`.
22. [`src/ServiceBroker.Net.Service/Grpc/GrpcConsumeStreamSession.cs`](../../../src/ServiceBroker.Net.Service/Grpc/GrpcConsumeStreamSession.cs)
    - Map `nack.FaultPublishes` to `DeliveryNackPayload.FaultPublishes`.
23. [`src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs`](../../../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs)
    - Pass `effectivePrincipal` into `ProcessNackAsync` -> `ProcessDeadLetterAsync`.
    - When `nack.FaultPublishes is { Count: > 0 }`:
      - Run **Layer 1** strict validation BEFORE savepoint rollback (sizes, non-null & non-fault `parsedEnvelope`, valid JSON `MessageEnvelope`, `sb-message-kind == "fault"`, `IsFaultUrn(envelope.MessageType)`, every URN in `effectiveTypes` belongs to exact derived fault URN set of `parsedEnvelope`). Log `EventId 3005` on rejection and reject with validation exception / clean rollback.
      - Run **Layer 2** `_authorizer.AuthorizeFaultPublish(principal, endpoint.EndpointName, effectiveTypes)` BEFORE savepoint rollback (on denial, outer SQL tx rolls back cleanly with zero poison strike).
      - After `_deadLetterRouter.SendToDeadLetterAsync(...)`, execute `_dispatcher.PublishOnTransactionAsync(...)` for each validated fault publish on the **exact same SQL transaction**.
      - Log `EventId 3004` and call `ServiceBrokerMetrics.RecordFaultPublished(endpoint.EndpointName, "service", nack.FaultPublishes.Count)`.

### `ServiceBroker.Net.Testing` (1)
24. [`src/ServiceBroker.Net.Testing/Transport/InMemoryBrokerState.cs`](../../../src/ServiceBroker.Net.Testing/Transport/InMemoryBrokerState.cs)
    - In `ProcessNack` (`DeadLetter` branch), validate and enqueue `settlement.FaultPublishes` via `EnqueuePublishedMessage(..., fromConsumerAck: false)` so `harness.Published.AnyAsync<Fault<T>>()`, `harness.Published.AnyAsync<Fault>()`, and in-memory `IConsumer<Fault<T>>` / `IConsumer<Fault>` work seamlessly.

---

## Deterministic Gate (Wave 3)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
