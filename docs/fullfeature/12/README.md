# Feature 12 Specification & Execution Plan: Batch Consumers (`IConsumer<Batch<T>>`)

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/12-batch-consumers.md`](../12-batch-consumers.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` (self-consistency validation; no baseline version pinned) remains enabled across all 5 packable packages (`Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`).
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #12 requires **zero** SQL Server version drops (SQL Server 2019, 2022, 2025, and Azure SQL MI all remain supported), **zero** SQL schema changes (`TopologyModel.CurrentSchemaVersion` stays `3`), **zero** new tables/queues/contracts/services, and **zero** DDL or least-privilege grant changes.
- **Wire Protocol:** Strictly additive optional field `bool allow_pipelined_batch_delivery = 7;` on `ConsumeStreamInit` in [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto) (defaults to `false`; zero impact on existing non-batch streams — see **D3**).
- **WebUI / Browser E2E Scope:** Feature #12 makes **zero** WebUI (`monitoring.html`) or Management REST API changes; no Live Browser E2E step is required.
- **Legal / Trademark Safety:** Zero third-party broker or framework trademarks in public XML docs, code comments, specs, or README updates.
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), single trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`).

---

## 1. Goal & Scope

Deliver broker-durable, lease-safe batch consumption (`IConsumer<Batch<TMessage>>`) in `ServiceBroker.Net` so bulk database writes, search indexing, analytics ingestion, and batched outbound HTTP calls can process up to `MessageLimit` messages per invocation while keeping full broker-held SQL transaction durability, lease heartbeating, Tier 1/2/4 retries/DLQ, Feature #05 resilience, Feature #09 fault publishing & lifecycle observers, OpenTelemetry batch span links, and zero-Docker `ITestHarness` parity.

### In Scope
- **`ServiceBroker.Net.Abstractions`:**
  - `Batch<TMessage>` (concrete `sealed class : IReadOnlyList<ConsumeContext<TMessage>>`), `BatchCompletionMode` (`MessageLimit`, `TimeLimit`, `Shutdown`), and `BatchOptions` (`MessageLimit`, `TimeLimit`, `ConcurrencyLimit`) in `ServiceBroker.Net.Messaging`.
  - `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(Type)` and wire-registration guards in `DefaultMessageTypeNameFormatter` / `MessageTypeRegistry` rejecting `Batch<T>` as a wire message type and rejecting nested `Batch<Batch<T>>`.
  - OpenTelemetry batch span helper `ServiceBrokerDiagnostics.StartClientBatchConsumeActivity(...)` (attaching up to `128` remote `ActivityLink`s from item `traceparent` headers), bounded tag `ServiceBrokerDiagnostics.Tags.ServiceBrokerBatchCompletionMode` + `BatchCompletionModes`, and bounded metrics `servicebroker.batch.size` / `servicebroker.batch.process.duration` in `ServiceBrokerMetrics`.
- **`protos/servicebroker/v1/broker.proto` & `ServiceBroker.Net.Service` (Minimal Opt-In Pipelining — see D3):**
  - Additive `bool allow_pipelined_batch_delivery = 7;` on `ConsumeStreamInit` (defaults to `false`).
  - Opt-in pipelined batch delivery inside `EndpointReceiveWorker` + `EndpointReceiveCoordinator` (`ConsumeSessionInit`, `ReceiveWorkerContext`, `GrpcConsumeStreamSession`) so `RECEIVE TOP (@N)` batches deliver all `N` messages immediately without blocking on message #0's ACK, return unused credits immediately, and validate `initial_credits <= MaxClientCreditsPerStream` fast on stream open.
- **`ServiceBroker.Net.Client`:**
  - `IReceiveEndpointConfigurator.ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null)` plus automatic `IConsumer<Batch<TMessage>>` support via `AddConsumer<T>()`, `AddConsumers(...)`, `ConfigureConsumer<T>()`, `ConsumerDefinition<TConsumer>`, and `ConfigureEndpoints()` (precedence: `Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`).
  - Endpoint validation rules (bounds, non-mixing of single & batch consumers for the same `MessageTypeUrn`, single batch consumer per `MessageTypeUrn` on an endpoint, credit window calculation & startup warning `EventId 8003`).
  - Per-stream `StreamBatchCoordinator`, `BatchDeliveryCollector` (`TimeProvider`-native `ITimer`, `MessageLimit`/`TimeLimit`/`Shutdown` flush, `ConcurrencyLimit` semaphore, disconnect abort), `ClientBatchConsumeContext<TMessage>`, and batch dispatch/settlement in `MessageDispatcher` / `DeliveryExecutionCoordinator` / `ConsumeStreamWorker`.
  - Per-item pre-batch validation (envelope/payload deserialization, TTL expiry, unhandled, `ExpectsResponse` rejection) so one bad message never poisons a healthy batch.
  - Full integration with `DeliveryLeaseHeartbeater`, `KillSwitchCoordinator.RecordBatchOutcomeAndGetCreditsToGrant`, `CircuitBreakerGate`, `EndpointRateLimiter`, `FaultEventFactory` (`PublishFaults`), `IReceiveObserver`, `IConsumeObserver`, and `IConsumeFilter`.
  - New `ClientLogEventIds`: `BatchFlushed = 8001`, `BatchImmediateRetryScheduled = 8002`, `BatchCreditsExceedDefaultServerLimit = 8003`.
- **`ServiceBroker.Net.Testing` (`ITestHarness`):**
  - `TestHarnessOptions.MaxClientCreditsPerStream` (default `256`), `InMemoryBrokerState` / `InMemoryEndpointQueue` credit & pipelined FIFO support, `ConsumerBindingResolver` batch matching, and `HarnessConsumeObserverFilter` batch + per-item observation (with safe non-serialization of `Batch<T>`).
- **Documentation & Verification:**
  - Dedicated documentation wave updating root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, [`docs/spec/08-reliability.md`](../../spec/08-reliability.md), and [`docs/operations-runbook.md`](../../operations-runbook.md).
  - Unit tests (`ManualTimeProvider`), real SQL Server Testcontainers E2E integration tests, `ArchitectureGuardTests`, Release build + 5-package `.nupkg` audit, and parallel dual read-only review.

### Out of Scope
- **`ServiceBroker.Net.Service` WebUI (`monitoring.html`) and Management REST API:** Feature #12 makes **zero** WebUI or Management API changes; no Live Browser E2E step is required.
- **SQL Server schema, DDL, or security model changes:** `TopologyModel.CurrentSchemaVersion` remains `3`; zero changes to `[sb].*` tables, queues, contracts, or ACL evaluation.
- **Request/Response (`IRequestClient<T>`) batching:** RPC requests carrying `ExpectsResponse = true` are rejected immediately with `RequestFault` (`NotSupportedException`) when routed to a batch consumer.
- **Per-item partial ACK/NACK within a batch consumer:** A batch invocation succeeds (all items `ACK`) or fails (all items retry/NACK together); per-item poison isolation happens strictly *before* buffering (malformed JSON / expired / unhandled / RPC).

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (Abstractions Public Contracts):** `Batch<TMessage>` (concrete `sealed class : IReadOnlyList<ConsumeContext<TMessage>>`), `BatchCompletionMode`, and `BatchOptions` compile with zero warnings (`TreatWarningsAsErrors=true`, zero `CA1715`/`IDE1006`), full XML docs, `RCS1060`/`IDE0130`/`IDE0161` compliance, and pass `EnablePackageValidation` in `ServiceBroker.Net.Abstractions`.
2. **AC-2 (Wire URN & Nested Batch Guards):** `DefaultMessageTypeNameFormatter.FormatMessageType` and `MessageTypeRegistry.Register` reject `Batch<T>` as a wire contract and reject nested `Batch<Batch<T>>` with a clear `ServiceBrokerConfigurationException`, while still allowing `IConsumer<Batch<Fault<T>>>` and polymorphic `IConsumer<Batch<IOrderEvent>>`.
3. **AC-3 (Fluent Registration & Precedence):** `ep.ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>?)`, `AddConsumer<T>()` + `ConfigureEndpoints()`, `AddConsumers(assembly)` + `ConfigureEndpoints()`, `ep.ConfigureConsumer<T>()`, and `ConsumerDefinition<TConsumer>` all bind `IConsumer<Batch<TMessage>>`, subscribe the endpoint to `TMessage`'s wire URN, register `TConsumer` as `Scoped`, and apply precedence `BatchOptions Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`.
4. **AC-4 (Endpoint Validation Rules):** `ClientConfigurationValidator` rejects: `MessageLimit < 1 || > 1000`, `TimeLimit <= Zero || > 30s`, `ConcurrencyLimit < 1 || > 64`, `EffectiveInitialCredits > 4096`, mixing single `IConsumer<T>` and `IConsumer<Batch<T>>` for the same `MessageTypeUrn` on one endpoint, and binding two distinct `IConsumer<Batch<T>>` types to the same `MessageTypeUrn` on one endpoint. Mixing distinct message types (e.g., `IConsumer<Batch<A>>` + `IConsumer<Batch<B>>` or `IConsumer<Batch<A>>` + `IConsumer<C>`) on one endpoint succeeds cleanly.
5. **AC-5 (`MessageLimit` Flush):** When `MessageLimit` messages arrive before `TimeLimit`, `BatchDeliveryCollector` flushes immediately with `Mode == BatchCompletionMode.MessageLimit`, exact `Count == MessageLimit`, accurate `FirstMessageReceived`/`LastMessageReceived`, and preserves arrival order.
6. **AC-6 (`TimeLimit` Flush via `TimeProvider`):** When `1 <= count < MessageLimit` messages arrive and virtual `TimeProvider` advances by `TimeLimit`, the partial batch flushes deterministically with `Mode == BatchCompletionMode.TimeLimit` (zero wall-clock flakiness).
7. **AC-7 (Graceful Shutdown Flush & Disconnect Abort):** On graceful host shutdown (`StopAsync` / `DrainRequest`) or `ServerDraining`, any buffered partial batch flushes immediately with `Mode == BatchCompletionMode.Shutdown` and settles before `CompleteRequestsAsync`. On abrupt gRPC stream disconnect, buffered items from the dead stream are discarded immediately with heartbeats/timers cancelled and zero settlement attempts sent on the reconnected stream.
8. **AC-8 (Lease Safety & Credit Flow-Control):** Every buffered delivery starts `DeliveryLeaseHeartbeater` *before* entering the batch buffer and keeps heartbeating until right before settlement. `ConsumeStreamInit.initial_credits` is sized to `EffectiveInitialCredits = Math.Max(ep.ConcurrencyLimit, sum(MessageLimit * BatchConcurrencyLimit))`, credits are replenished *only* after items settle (never on buffer enqueue), and `Service` (and `Testing`) rejects `allow_pipelined_batch_delivery == true` when `initial_credits > MaxClientCreditsPerStream` with `InvalidArgument` / `ServiceBrokerConfigurationException`.
9. **AC-9 (Pre-Batch Per-Item Isolation):** Corrupt JSON envelopes/payloads (`DeserializationFailed`), expired messages (`ExpiredMessagePolicy`), unhandled message types (`UnhandledMessagePolicy`), and `ExpectsResponse == true` RPC deliveries (`RequestFault` with `NotSupportedException`) settle immediately per item and replenish 1 credit without poisoning or delaying healthy items in the batch.
10. **AC-10 (Downstream Outgoing Buffering & Atomicity):** Downstream `SendAsync`/`PublishAsync`/`ScheduleSendAsync`/`SchedulePublishAsync` called on an individual item `ConsumeContext<TMessage>` attach to that item's `DeliveryAck`; calls made on the batch `ConsumeContext<Batch<TMessage>>` attach to the **last** item's `DeliveryAck` (settled after items `0..N-2`). On Tier 1 retry or terminal failure, all item buffers are cleared before retry/NACK (zero duplicate outgoing messages). Calling `RespondAsync` on the batch context throws `NotSupportedException`.
11. **AC-11 (Tier 1/2/4 Failure, `PublishFaults`, Resilience & Observers):** Throwing inside `IConsumer<Batch<TMessage>>` applies Tier 1 immediate retry across the same batch items (fresh `AsyncServiceScope`, updated `RetryAttempt`); on terminal failure, every item settles individually per its own `RedeliveryAttempt` (Tier 2 `DelayedRedelivery` or Tier 4 `DeadLetter`), emitting per-item atomic `Fault<TMessage>` events when `PublishFaults == true`. `KillSwitchCoordinator` tracks 1 logical batch outcome while holding/restoring all `N` credits with zero credit leaks; `CircuitBreakerGate`, `EndpointRateLimiter`, `IConsumeFilter`, `IReceiveObserver` (per delivery), and `IConsumeObserver` (per batch attempt) all execute cleanly.
12. **AC-12 (OpenTelemetry Links, Metrics & Logging):** `StartClientBatchConsumeActivity` creates a `process {endpoint}` `Consumer` span with `ActivityLink`s (up to `128`) referencing each item's remote W3C `traceparent`, tagged with `messaging.batch.message_count` and `servicebroker.batch.completion_mode`. Bounded metrics `servicebroker.batch.size` and `servicebroker.batch.process.duration` record with `MetricEndpointName` (`tmp:*` safe). Structured logs emit `EventId 8001`–`8003`.
13. **AC-13 (`ServiceBroker.Net.Testing` Parity):** `ITestHarness` supports `IConsumer<Batch<T>>` with `ManualTimeProvider` `TimeLimit` flush, `harness.Consumed.SelectAsync<Batch<T>>()` AND `harness.Consumed.SelectAsync<T>()`, `IConsumerTestHarness<TConsumer>`, `harness.Faulted`, `harness.DeadLettered`, `PublishFaults`, `PartitionKey` FIFO pipelining, and `TestHarnessOptions.MaxClientCreditsPerStream` validation — all zero-Docker.
14. **AC-14 (Architecture Guards):** `ArchitectureGuardTests` passes with zero regressions (zero new namespaces, zero DAG edge changes, zero `SqlClient`/`Grpc` leaks, zero `WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`, `RCS1060`/`IDE0130` clean).
15. **AC-15 (Documentation Completeness):** Root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, `docs/spec/08-reliability.md`, and `docs/operations-runbook.md` document batch consumers, credit/worker/transaction sizing, and `ITestHarness` usage with pure LF line endings and zero third-party trademarks.
16. **AC-16 (SQL Server Integration, 5-Package Audit & Dual Review):** Real SQL Server Testcontainers `BatchConsumerSqlIntegrationTests` passes (200 messages in batches of 25 unordered + single `PartitionKey`, partial tail `TimeLimit` flush, graceful shutdown flush, abrupt consumer kill mid-batch verifying zero committed message loss, terminal failure DLQ + `Fault<T>`, and credit limit rejection); Release build + all 5 `.nupkg` packages pass validation; parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major).

---

## 3. Concrete Architectural Decisions & Trade-Offs (`D1` – `D8`)

### D1. Concrete `public sealed class Batch<TMessage>` (Not `interface Batch<out TMessage>`)
- **Analyzer Constraint:** `.editorconfig` sets `dotnet_naming_rule.interfaces_should_be_begins_with_i.severity = warning` (`IDE1006`) and `Directory.Build.props` enables `AnalysisLevel=latest-recommended` (`CA1715`) + `TreatWarningsAsErrors=true`. A `public interface Batch<out TMessage>` would violate both rules and still require an internal implementation class.
- **Decision:** Define **`public sealed class Batch<TMessage> : IReadOnlyList<ConsumeContext<TMessage>> where TMessage : class`** in `ServiceBroker.Net.Messaging` (consistent with Feature #09's concrete `Fault<TMessage>`).
  - Preserves exact `IConsumer<Batch<TMessage>>` ergonomics with zero `CA1715`/`IDE1006` suppressions. (Add a trademark-free `CA1710` justification attribute only if `CA1710` triggers on `IReadOnlyList<T>`.)
  - Directly constructible in user unit tests (`new Batch<TMessage>(items, firstReceived, lastReceived, mode)` — validates non-null, non-empty `items` and defensively copies to an immutable array).
- **Trade-off:** C# classes are invariant in `TMessage`. Polymorphic `IConsumer<Batch<IOrderEvent>>` still works seamlessly because each concrete payload is deserialized via `PolymorphicPayloadDeserializer.Deserialize<IOrderEvent>` when constructing each `ConsumeContext<IOrderEvent>`.

### D2. `BatchOptions`, Registration API & Endpoint Mixing Rules
- **`BatchOptions` (`ServiceBroker.Net.Messaging`):**
  - `MessageLimit = 100` (valid range `1..1_000`)
  - `TimeLimit = TimeSpan.FromSeconds(1)` (valid range `> TimeSpan.Zero` and `<= TimeSpan.FromSeconds(30)`)
  - `ConcurrencyLimit = 1` (valid range `1..64`)
  - Internal `Clone()` helper prevents post-configuration mutation from corrupting compiled snapshots.
- **Registration API:** `IReceiveEndpointConfigurator.ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null)`, plus automatic recognition of `IConsumer<Batch<TMessage>>` in `AddConsumer<T>()`, `AddConsumers(...)`, `ConfigureConsumer<T>()`, `ConsumerDefinition<TConsumer>`, and `ConfigureEndpoints()` (precedence: `Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`).
- **Mixing Rules:** Disallow mixing single `IConsumer<T>` and `IConsumer<Batch<T>>` for the same `MessageTypeUrn` on one endpoint, and disallow two distinct batch consumer types for the same `MessageTypeUrn` on one endpoint. Allow distinct message types on one endpoint (e.g., `Batch<A>` + `Batch<B>`, or `Batch<A>` + `C`).

### D3. Minimal Opt-In Pipelined Batch Delivery in `ServiceBroker.Net.Service` (Zero Schema Changes)
- **Verified Server Defaults:** `MaxClientCreditsPerStream = 256`, `MaxTotalSqlReceiveWorkers = 64`, `DialogPoolSize = 16`, `DeliveryLeaseTimeout = 30s`, `MaxDeliveryLeaseDuration = 5m`.
- **SQL Server Service Broker Physics:** `EndpointReceiveWorker.ProcessBatchAsync` currently sends **1** message and **blocks on `delivery.WaitForSettlementAsync()`** before sending the next message in a `RECEIVE TOP (@N)` batch (preserving strict per-conversation-group FIFO for standard consumers). SQL Server locks one `conversation_group_id` per active `RECEIVE` transaction, and `DialogPoolSize` defaults to `16` (or `1` conversation group for a single `PartitionKey`). Without opt-in pipelining, a batch consumer requesting `MessageLimit = 25` or `100` could never reach `MessageLimit` on default settings — stalling until `TimeLimit` on every batch and flushing batches of `16` (or `1` for partitioned messages).
- **Decision:** Add ONE strictly additive optional field `bool allow_pipelined_batch_delivery = 7;` on `ConsumeStreamInit` (defaults to `false`, leaving existing non-batch consumers **100% untouched**):
  1. When `allow_pipelined_batch_delivery == true`:
     - `EndpointReceiveCoordinator` validates `init.InitialCredits <= _options.MaxClientCreditsPerStream` (throwing `ServiceBrokerConfigurationException` -> gRPC `InvalidArgument` instead of deadlocking silently).
     - `EndpointReceiveCoordinator` computes `workerCount = Math.Clamp(Math.Min(initialCredits, Math.Max(_options.DialogPoolSize, initialCredits / effectiveBatchSize)), 1, Math.Max(1, _options.MaxTotalSqlReceiveWorkers))` (idle workers wait on `CreditWindow.WaitAsync()` *before* opening a SQL connection).
     - `EndpointReceiveWorker.ProcessPipelinedBatchAsync` handles system messages and Tier-3 poison quarantines, pipelines `SendDeliveryAsync` for all application messages in the `RECEIVE TOP (@N)` batch, **immediately returns unused credits** (`acquiredCredits - deliveredAppMessages`), and awaits each item's `PendingDelivery.WaitForSettlementAsync` in order while creating `SAVE TRANSACTION sb_msg_i` right before settlement.
     - If any item requires `RollbackOuterTransaction == true` (e.g., client killed mid-batch or lease expired), all remaining pending items are cleaned up and the outer SQL transaction rolls back cleanly with **zero committed message loss**.
  2. Client sets `AllowPipelinedBatchDelivery = HasBatchConsumers`, `EffectiveInitialCredits = Math.Max(ep.ConcurrencyLimit, sum(MessageLimit * BatchConcurrencyLimit))`, and `EffectiveReceiveBatchSize = Math.Clamp(Math.Max(ep.ReceiveBatchSize, maxBatchMessageLimit), 1, MaxReceiveBatchSize)`.
  3. **Zero** SQL schema changes (`CurrentSchemaVersion` stays `3`), **zero** WebUI/Management API changes, and **zero** changes to `EndpointReceiveCoordinator`'s existing 8-parameter constructor signature (`ServiceCoordinatorAndReplyDecompositionUnitTests.cs:174`).

### D4. `ClientBatchConsumeContext<TMessage>` & Outgoing Buffering Atomicity
- Each item in `Batch<TMessage>` is a real `ClientConsumeContext<TMessage>` with its own `AtomicOutgoingBuffer` (`itemBuffers[i]`).
- `ClientBatchConsumeContext<TMessage>`: fresh `Guid.CreateVersion7()` `MessageId`; `MessageType`/`MessageTypes`/`SchemaVersion`/`SourceService`/`DestinationService` from `batch[0]`; shared `CorrelationId`/`ConversationId` only when all items share the same non-null value (otherwise `null`); `CausationId = null`, `ResponseService = null`, empty `Headers`; `SentAt = batch[0].SentAt`; `ExpiresAt = min non-null ExpiresAt`; `BrokerInfo = batch[^1].BrokerInfo`; `RespondAsync(...)` throws `NotSupportedException`.
- Batch-level outgoing `SendAsync`/`PublishAsync`/`Schedule*Async` attach to `itemBuffers[^1]` (the **last** item's `DeliveryAck`, settled after items `0..N-2`). On Tier 1 retry or terminal failure, all item buffers are cleared before retry/NACK.

### D5. Per-Stream `StreamBatchCoordinator` & `BatchDeliveryCollector` Lifecycle
- Created inside `ConsumeStreamWorker.PumpStreamEventsAsync` when `_endpoint.HasBatchConsumers == true` (never shared across reconnects).
- `DeliveryExecutionCoordinator` records initial lease expiry in `StreamDeliveryTracker` and starts `DeliveryLeaseHeartbeater` **before** pre-batch validation and **before** buffering; cancels heartbeats only right before settlement or on stream abort.
- `MessageDispatcher.PrepareBatchCandidateAsync` validates envelope JSON, upcasting, TTL expiry, consumer binding, `ExpectsResponse`, and `TMessage` payload deserialization *before* buffering so bad items settle immediately and replenish 1 credit.
- Flush triggers: `MessageLimit` (immediate), `TimeLimit` (`TimeProvider.CreateTimer`, 100% deterministic under `ManualTimeProvider`), and `Shutdown` (`stopAcceptingToken` / `ServerDraining` / `DrainRequest`). On stream abort, timers/heartbeats cancel and buffered items are discarded with zero stale settlements.
- `SemaphoreSlim(BatchOptions.ConcurrencyLimit)` bounds concurrent batch invocations. Credits replenish strictly *after* settlement.

### D6. Failure, Retry, DLQ, Feature #05 Resilience & Feature #09 Faults/Observers
- Fresh `AsyncServiceScope` per batch attempt; FIFO `IConsumeFilter` wraps `CircuitBreakerGate` -> `IConsumer<Batch<TMessage>>.ConsumeAsync`.
- Tier 1 immediate retry clears all item buffers, increments `retryAttempt`, logs `EventId 8002`, and retries the exact same batch items.
- On terminal failure, each item settles individually using its own `RedeliveryAttempt` (Tier 2 `DelayedRedelivery` or Tier 4 `DeadLetter`) and emits atomic per-item `Fault<TMessage>` when `PublishFaults == true` (preserving 5-layer fault-of-fault suppression and oversized fallback).
- `KillSwitchCoordinator.RecordBatchOutcomeAndGetCreditsToGrant(deliveryIds, outcome)` tracks 1 logical window outcome while accurately holding/restoring all `N` credits.
- `IReceiveObserver` fires once per broker delivery; `IConsumeObserver` fires once per batch consumer attempt.

### D7. OpenTelemetry Spans, Bounded Metrics & Event IDs
- `ServiceBrokerDiagnostics.StartClientBatchConsumeActivity(...)` creates `process {endpoint}` (`ActivityKind.Consumer`) with up to `128` `ActivityLink`s from item `traceparent` headers, tagged with `messaging.batch.message_count` and `servicebroker.batch.completion_mode` (`"message_limit"`, `"time_limit"`, `"shutdown"`).
- Bounded metrics on `ServiceBrokerMetrics` (always using `MetricEndpointName` for `"tmp:*"` safety): `servicebroker.batch.size` (`Histogram<int>`, `{message}`) and `servicebroker.batch.process.duration` (`Histogram<double>`, `ms`).
- `ClientLogEventIds`: `BatchFlushed = 8001` (`Debug`), `BatchImmediateRetryScheduled = 8002` (`Warning`), `BatchCreditsExceedDefaultServerLimit = 8003` (`Warning`).

### D8. `ServiceBroker.Net.Testing` (`ITestHarness`) Parity
- `TestHarnessOptions.MaxClientCreditsPerStream = 256`.
- `InMemoryBrokerState.OpenConsumeStream` validates `AllowPipelinedBatchDelivery && EffectiveInitialCredits > MaxClientCreditsPerStream` -> `ServiceBrokerConfigurationException`, and passes `EffectiveInitialCredits` to `InMemoryEndpointQueue`.
- `InMemoryEndpointQueue` skips the single-in-flight `_inFlightPartitionKeys` throttle when `AllowPipelinedBatchDelivery == true` (preserving FIFO delivery order) and uses `EffectiveInitialCredits` in `CompleteAbandon`.
- `ConsumerBindingResolver` matches `binding.BatchMessageType`.
- `HarnessConsumeObserverFilter` detects `Batch<T>` via `IsClosedGenericBatchType`, stores `EmptyPayload` for the synthetic batch wrapper record (avoiding invalid JSON serialization of `ConsumeContext<T>`), and records individual item `T` records normally.

---

## 4. Configuration & Usage Examples

```csharp
builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseGrpc("https://localhost:5001");

    bus.ReceiveEndpoint("telemetry-ingest", ep =>
    {
        ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
        {
            batch.MessageLimit = 50;
            batch.TimeLimit = TimeSpan.FromSeconds(1);
            batch.ConcurrencyLimit = 2;
        });
    });
});

public sealed class TelemetryBatchConsumer(ITelemetryRepository repository)
    : IConsumer<Batch<TelemetryEvent>>
{
    public async Task ConsumeAsync(ConsumeContext<Batch<TelemetryEvent>> context, CancellationToken cancellationToken)
    {
        IReadOnlyList<TelemetryEvent> items = [.. context.Message.Select(static item => item.Message)];
        await repository.BulkInsertAsync(items, cancellationToken);
    }
}
```

---

## 5. Public Contracts, Protobuf, DI Lifetimes, Event IDs, Metrics & Namespace DAG

### `protos/servicebroker/v1/broker.proto`
- `ConsumeStreamInit`: add `bool allow_pipelined_batch_delivery = 7;`

### `ServiceBroker.Net.Abstractions`, `Client` & `Testing` Public Additions
- `BatchCompletionMode` (`MessageLimit`, `TimeLimit`, `Shutdown`)
- `BatchOptions` (`MessageLimit = 100`, `TimeLimit = 1s`, `ConcurrencyLimit = 1`)
- `Batch<TMessage> : IReadOnlyList<ConsumeContext<TMessage>>` (`FirstMessageReceived`, `LastMessageReceived`, `Mode`, `Count`, `this[int]`, `GetEnumerator()`)
- `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(Type)`
- `ServiceBrokerDiagnostics`: `Tags.ServiceBrokerBatchCompletionMode`, `BatchCompletionModes`, `StartClientBatchConsumeActivity(...)`
- `ServiceBrokerMetrics`: `servicebroker.batch.size`, `servicebroker.batch.process.duration`, `RecordBatchConsumed(...)`
- `IReceiveEndpointConfigurator.ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null)`
- `TestHarnessOptions.MaxClientCreditsPerStream` (`int`, default `256`)

### DI Lifetimes, Event IDs & Namespace DAG
- **DI Lifetimes:** Batch consumers are `Scoped` (fresh `AsyncServiceScope` per batch attempt); `StreamBatchCoordinator` and `BatchDeliveryCollector` are stream-scoped runtime instances created and disposed inside `ConsumeStreamWorker.PumpStreamEventsAsync`. Zero new DI service registrations required.
- **Client Log Event IDs (`ClientLogEventIds`):** `BatchFlushed = 8001` (`Debug`), `BatchImmediateRetryScheduled = 8002` (`Warning`), `BatchCreditsExceedDefaultServerLimit = 8003` (`Warning`).
- **Namespace DAG:** Zero new namespaces and zero DAG edge changes in `ArchitectureGuardTests`. (Do **not** add `using ServiceBroker.Net.Client;` inside `Client/Runtime/`.)

---

## 6. Execution Rules, 6-Wave Plan & Risk Matrix

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–5 run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (plus `dotnet pack` in Waves 1 & 3, markdown/LF/trademark checks in Wave 4, and SQL integration tests in Wave 5).
3. **Final Gate & Parallel Dual Review (Wave 6):** Release build + all-5 `.nupkg` validation audit, Release unit + SQL integration tests, parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure. (No browser E2E step — WebUI is untouched.)
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-abstractions-batch-contracts-and-diagnostics.md`](./wave-1-abstractions-batch-contracts-and-diagnostics.md) | `dotnet-implementer` (sequential) | `BatchCompletionMode`, `BatchOptions`, `Batch<TMessage>`, formatter/registry guards, `StartClientBatchConsumeActivity` + batch histograms, `BatchAbstractionsTests`. | Format + Build + Pack (`Abstractions`) + Unit |
| **Wave 2** | [`wave-2-client-batch-engine-config-and-service-pipelining.md`](./wave-2-client-batch-engine-config-and-service-pipelining.md) | `dotnet-implementer` (sequential) | `broker.proto` field `7`, minimal opt-in `Service` pipelining + credit validation, `ConfigureBatchConsumer`, validation/precedence, `StreamBatchCoordinator`, `BatchDeliveryCollector`, `ClientBatchConsumeContext<T>`, `KillSwitchCoordinator` batch credits, `BatchConsumerClientTests`. | Format + Build + Unit |
| **Wave 3** | [`wave-3-testing-harness-parity-and-unit-tests.md`](./wave-3-testing-harness-parity-and-unit-tests.md) | `dotnet-implementer` (sequential) | `TestHarnessOptions.MaxClientCreditsPerStream`, `InMemoryBrokerState` / `InMemoryEndpointQueue` pipelined FIFO parity, `ConsumerBindingResolver` + `HarnessConsumeObserverFilter`, `BatchConsumerTestingHarnessTests`. | Format + Build + Pack (`Client`, `Testing`) + Unit |
| **Wave 4** | [`wave-4-documentation-and-readme-updates.md`](./wave-4-documentation-and-readme-updates.md) | `dotnet-implementer` (sequential) | Update root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, `docs/spec/08-reliability.md`, and `docs/operations-runbook.md` (pure LF, zero trademarks). | LF/BOM/Trademark/Link check + Format + Build |
| **Wave 5** | [`wave-5-sql-integration-tests-and-architecture-guards.md`](./wave-5-sql-integration-tests-and-architecture-guards.md) | `dotnet-implementer` (sequential) | Real SQL Server Testcontainers `BatchConsumerSqlIntegrationTests` (7 scenarios) + `ArchitectureGuardTests` & regression checks. | Format + Build + Unit + SQL Integration |
| **Wave 6** | [`wave-6-release-gate-packaging-audit-and-dual-review.md`](./wave-6-release-gate-packaging-audit-and-dual-review.md) | Gate + Dual Reviewers (read-only) | Release gate + all-5 `.nupkg` audit, Release unit + SQL integration tests, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (max 3 fix rounds), status closure. | Full Release Gate + Dual `PASS` |

### Key Risks & Mitigations
| Risk | Mitigation |
| :--- | :--- |
| SQL conversation-group stall without opt-in pipelining (D3) | Additive `allow_pipelined_batch_delivery = 7` + opt-in `ProcessPipelinedBatchAsync` with immediate unused-credit return and per-item `SAVE TRANSACTION sb_msg_i`; non-batch streams untouched. |
| Credit deadlock when `MessageLimit * ConcurrencyLimit > MaxClientCreditsPerStream` | Server & `Testing` reject with `InvalidArgument` / `ServiceBrokerConfigurationException`; client fails fast on startup and warns via `EventId 8003`. |
| `KillSwitchCoordinator` credit leak across multi-item batches | `RecordBatchOutcomeAndGetCreditsToGrant(deliveryIds, outcome)` tracks 1 logical window outcome and holds/restores all `N` credits. |
| Single bad/expired/RPC message poisoning a healthy batch | `PrepareBatchCandidateAsync` validates and settles invalid/expired/unhandled/RPC items immediately before buffering. |
| Stale buffered deliveries leaking across gRPC reconnect | `StreamBatchCoordinator` is strictly per-stream; `streamAbortToken` cancels timers/heartbeats and discards buffered items without settling on the next stream. |
| `HarnessConsumeObserverFilter` crashing serializing `Batch<T>` | Detects `Batch<T>` via `IsClosedGenericBatchType`, stores `EmptyPayload` for the wrapper record, and records individual item `T` records normally. |
| `CA1715` / `IDE1006` / `CA1710` breaking `TreatWarningsAsErrors` | Concrete `public sealed class Batch<TMessage>` eliminates `CA1715`/`IDE1006`; add trademark-free `CA1710` justification only if triggered. |
| `EndpointReceiveCoordinator` constructor test regression | `ServiceCoordinatorAndReplyDecompositionUnitTests.cs:174` asserts `8` constructor parameters — Wave 2 MUST keep parameter count at `8`. |
| `Client` namespace cycle | Do NOT add `using ServiceBroker.Net.Client;` inside `Client/Runtime/` (`ArchitectureGuardTests` enforces acyclic DAG). |
