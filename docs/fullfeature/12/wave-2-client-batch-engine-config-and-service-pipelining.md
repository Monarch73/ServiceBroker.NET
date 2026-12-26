# Wave 2 — Client Batch Engine, Config & Minimal Opt-In Service Pipelining

## Goal

Implement the additive `allow_pipelined_batch_delivery = 7` wire flag, minimal opt-in pipelined batch delivery in `ServiceBroker.Net.Service` (preserving 100% of existing non-batch behavior and zero SQL schema changes), and the full client-side batch collection, dispatch, retry, fault, resilience, observer, and credit-accounting engine in `ServiceBroker.Net.Client`.

> **Critical Guardrail — `EndpointReceiveCoordinator` Constructor:** `ServiceCoordinatorAndReplyDecompositionUnitTests.cs:174` asserts `EndpointReceiveCoordinator` has exactly **`8`** constructor parameters. Do **not** add or remove constructor parameters.
>
> **Critical Guardrail — `Client` Namespace DAG:** `ArchitectureGuardTests` enforces an acyclic namespace DAG. Do **not** add `using ServiceBroker.Net.Client;` inside `ServiceBroker.Net.Client.Runtime`. Place any shared client constants or helpers in `ServiceBroker.Net.Client.Configuration` (or check existing references first).

---

## 1. Wire Protocol & Minimal Opt-In `Service` Pipelining (Zero Schema Changes)

### `protos/servicebroker/v1/broker.proto` (1 Modified)
- In `message ConsumeStreamInit`, add field `7`:
  ```protobuf
  bool allow_pipelined_batch_delivery = 7;
  ```

### `ServiceBroker.Net.Service` (5 Modified)
1. **`Broker/ConsumeSessionInit.cs`:** Add `bool AllowPipelinedBatchDelivery = false`.
2. **`Broker/ReceiveWorkerContext.cs`:** Add `bool AllowPipelinedBatchDelivery = false`.
3. **`Grpc/GrpcConsumeStreamSession.cs`:** Map `wireInit.AllowPipelinedBatchDelivery` into `ConsumeSessionInit`.
4. **`Broker/EndpointReceiveCoordinator.cs`:**
   - When `init.AllowPipelinedBatchDelivery == true` and `init.InitialCredits > _options.MaxClientCreditsPerStream`, throw `ServiceBrokerConfigurationException` (maps to gRPC `StatusCode.InvalidArgument`) with an actionable message.
   - Compute pipelined `workerCount`:
     `Math.Clamp(Math.Min(initialCredits, Math.Max(_options.DialogPoolSize, initialCredits / effectiveBatchSize)), 1, Math.Max(1, _options.MaxTotalSqlReceiveWorkers))`
   - Pass `AllowPipelinedBatchDelivery` through `ReceiveWorkerContext`.
5. **`Broker/EndpointReceiveWorker.cs`:**
   - Leave the existing sequential `ProcessBatchAsync` path **100% untouched** when `!workerContext.AllowPipelinedBatchDelivery || batch.Count <= 1`.
   - Add `ProcessPipelinedBatchAsync`:
     - Handle system messages and Tier-3 poison quarantines immediately.
     - Pipeline `SendDeliveryAsync` for all application messages in the `RECEIVE TOP (@N)` batch without waiting for item `0`'s ACK.
     - **Immediately return unused credits** (`acquiredCredits - deliveredAppMessages`) so sibling workers pull from other dialogs right away.
     - Await each item's `PendingDelivery.WaitForSettlementAsync` in order while creating `SAVE TRANSACTION sb_msg_i` right before `_settlementProcessor.ProcessSettlementAsync`.
     - If any item returns `RollbackOuterTransaction == true`, cancel/clean up remaining pending items and roll back the outer SQL transaction cleanly (zero committed message loss).

---

## 2. New Internal Files in `ServiceBroker.Net.Client/Runtime/` (7)

1. **`BufferedBatchItem.cs`** (`internal sealed class`) — holds `ReceivedClientDelivery`, `MessageEnvelope`, `object Payload`, `Type MessageType`, `Type ConsumerType`, `AtomicOutgoingBuffer`, `DeliveryLeaseHeartbeater` cancellation handle, `TaskCompletionSource`, and `ServiceBrokerReceiveInfo`.
2. **`BatchCandidateKind.cs`** (`internal enum`) — `ReadyToBuffer`, `AlreadySettled`.
3. **`BatchCandidateResult.cs`** (`internal readonly record struct`) — carries `Kind` and optional `BufferedBatchItem`.
4. **`BatchDeliveryCollector.cs`** (`internal sealed class`) — manages per-message-type buffering, `MessageLimit` immediate flush, `TimeLimit` flush via `TimeProvider.CreateTimer` (armed on `0 -> 1` transition), `Shutdown` flush, `ConcurrencyLimit` `SemaphoreSlim`, and disconnect abort (cancels timer, discards items cleanly without settling).
5. **`StreamBatchCoordinator.cs`** (`internal sealed partial class`) — per-stream coordinator mapping each batch `MessageTypeUrn` to its `BatchDeliveryCollector`, handling `FlushAllAsync(BatchCompletionMode.Shutdown)` and `AbortAsync()`.
6. **`ClientBatchConsumeContext.cs`** (`internal sealed class ClientBatchConsumeContext<TMessage> : ConsumeContext<Batch<TMessage>>`) — implements **D4** (fresh `Guid.CreateVersion7()` `MessageId`, uniform-only `CorrelationId`/`ConversationId`, `CausationId = null`, `ResponseService = null`, empty `Headers`, `SentAt = batch[0].SentAt`, earliest non-null `ExpiresAt`, `BrokerInfo = batch[^1].BrokerInfo`, `RespondAsync` throws `NotSupportedException`, outgoing `Send`/`Publish`/`Schedule*` buffer into `itemBuffers[^1]`).
7. **`BatchDispatchOutcome.cs`** (`internal readonly record struct`) — carries per-item settlements, `ResilienceOutcome`, `BatchCompletionMode`, and elapsed duration.

---

## 3. Modified Files in `ServiceBroker.Net.Client` (14)

- **`ServiceBrokerClientDefaults.cs`:** `DefaultBatchMessageLimit = 100`, `MaxBatchMessageLimit = 1_000`, `DefaultBatchTimeLimit = TimeSpan.FromSeconds(1)`, `MaxBatchTimeLimit = TimeSpan.FromSeconds(30)`, `DefaultBatchConcurrencyLimit = 1`, `MaxBatchConcurrencyLimit = 64`, `DefaultMaxClientCreditsPerStream = 256`, `MaxBatchTotalCredits = 4_096`.
- **`Configuration/IReceiveEndpointConfigurator.cs`:** Add `ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null) where TConsumer : class, IConsumer<Batch<TMessage>> where TMessage : class;`.
- **`Configuration/ReceiveEndpointConfigurator.cs`:** Store `_batchConsumerOptions` dictionary, implement `ConfigureBatchConsumer`, preserve/merge across `Clone` and `ApplyExplicitOverridesTo` (precedence: `Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`).
- **`Configuration/ConsumerMessageBinding.cs`:** Add optional `BatchOptions? BatchOptions = null`, computed `bool IsBatch`, `Type? BatchMessageType`.
- **`Configuration/ClientEndpointRegistration.cs`:** Add computed `HasBatchConsumers`, `AllowPipelinedBatchDelivery`, `EffectiveInitialCredits`, `EffectiveReceiveBatchSize`.
- **`Configuration/ClientConfigurationValidator.cs`:** Validate `BatchOptions` bounds (`MessageLimit` `1..1000`, `TimeLimit` `(0, 30s]`, `ConcurrencyLimit` `1..64`), `EffectiveInitialCredits <= 4096`, reject nested `Batch<Batch<T>>`, reject mixing single `IConsumer<T>` and `IConsumer<Batch<T>>` for the same `MessageTypeUrn` on one endpoint, and reject two distinct batch consumers for the same `MessageTypeUrn` on one endpoint.
- **`Configuration/ServiceBrokerClientConfigurator.cs`:** Automatically recognize `IConsumer<Batch<TMessage>>` in `AddConsumer<T>()`, `AddConsumers(...)`, `ConfigureConsumer<T>()`, `ConsumerDefinition<TConsumer>`, and `ConfigureEndpoints()`, compiling `BatchOptions` into `ConsumerMessageBinding`.
- **`Resilience/ClientLogEventIds.cs`:** Add `BatchFlushed = 8001`, `BatchImmediateRetryScheduled = 8002`, `BatchCreditsExceedDefaultServerLimit = 8003`.
- **`Resilience/KillSwitchCoordinator.cs`:** Add `RecordBatchOutcomeAndGetCreditsToGrant(IReadOnlyList<string> deliveryIds, ResilienceOutcome outcome)` tracking 1 logical outcome and all `N` held/restored credits.
- **`Transport/GrpcProtoMapper.cs`:** Set `InitialCredits = endpoint.EffectiveInitialCredits`, `ReceiveBatchSize = endpoint.EffectiveReceiveBatchSize`, and `AllowPipelinedBatchDelivery = endpoint.AllowPipelinedBatchDelivery`.
- **`Runtime/MessageDispatcher.cs`:** Add `PrepareBatchCandidateAsync` (per-item pre-batch envelope/upcast/TTL/binding/`ExpectsResponse`/payload validation) and `DispatchBatchAsync<TMessage>` (reusing `BuildRetryExecutionPlan`, `TryScheduleImmediateRetryAsync`, `FaultEventFactory`, `PolymorphicPayloadDeserializer`, `BrokerObserverHub`, and `FilterPipelineExecutor`; clearing all item buffers on retry/failure; per-item `RedeliveryAttempt` terminal settlement + atomic `Fault<T>`).
- **`Runtime/DeliveryExecutionCoordinator.cs`:** Factor shared heartbeat start/stop, settlement send, metrics (`MetricEndpointName` `"tmp:*"` safe), and credit replenishment helpers cleanly between single and batch paths.
- **`Runtime/ConsumeStreamWorker.cs`:** Create/dispose per-stream `StreamBatchCoordinator` inside `PumpStreamEventsAsync` when `_endpoint.HasBatchConsumers == true`; flush on `ServerDraining` / `stopAcceptingToken` / `SendDrainAsync`; abort on abrupt stream drop; fail fast on `ServiceBrokerConfigurationException` for batch credit rejection.
- **`Runtime/ServiceBrokerClientHostedService.cs`:** Emit startup warning `EventId 8003` when `endpoint.HasBatchConsumers && endpoint.EffectiveInitialCredits > ServiceBrokerClientDefaults.DefaultMaxClientCreditsPerStream`.

---

## 4. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/BatchConsumerClientTests.cs`** using the repo's `ManualTimeProvider` covering:
- `ConfigureBatchConsumer`, `AddConsumer`/`ConfigureEndpoints`, and `ConsumerDefinition<T>` precedence.
- All validation errors (bounds, `EffectiveInitialCredits > 4096`, single+batch mix same URN, duplicate batch same URN, nested `Batch<Batch<T>>`) and allowed mixed distinct message types.
- `MessageLimit`, `TimeLimit` (deterministic via `ManualTimeProvider`), and `Shutdown` flush modes with exact `FirstMessageReceived`/`LastMessageReceived`.
- Abrupt disconnect abort discards buffered items without settling on the next stream.
- `ClientBatchConsumeContext<T>` metadata rules (`CorrelationId` uniform vs mixed, `RespondAsync` throws `NotSupportedException`, batch outgoing attached to last item `DeliveryAck`, cleared on retry/failure).
- Pre-batch isolation (corrupt JSON, expired, unhandled, `ExpectsResponse` RPC).
- `KillSwitchCoordinator.RecordBatchOutcomeAndGetCreditsToGrant` exact credit accounting (no leaks across Open/HalfOpen/Closed).
- `GrpcProtoMapper` sets `InitialCredits`, `ReceiveBatchSize`, and `AllowPipelinedBatchDelivery`.

---

## 5. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (confirming `ArchitectureGuardTests` and `ServiceCoordinatorAndReplyDecompositionUnitTests` pass!).
