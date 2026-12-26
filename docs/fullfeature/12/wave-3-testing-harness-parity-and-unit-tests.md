# Wave 3 — Testing Harness Parity & Comprehensive Unit Tests

## Goal

Bring full Feature #12 (`IConsumer<Batch<T>>`) parity to `ServiceBroker.Net.Testing` (`ITestHarness`) with zero Docker/SQL dependency, including `MaxClientCreditsPerStream` validation, pipelined FIFO delivery for `PartitionKey` messages, deterministic virtual-time `TimeLimit` flushing via `ManualTimeProvider`, and safe `HarnessConsumeObserverFilter` recording of both `Batch<T>` and individual item `T` records.

---

## 1. Modified Files in `ServiceBroker.Net.Testing` (5)

1. **`src/ServiceBroker.Net.Testing/TestHarnessOptions.cs`**
   - Add `public int MaxClientCreditsPerStream { get; set; } = 256;` matching `ServiceBroker.Net.Service`'s default server limit.
2. **`src/ServiceBroker.Net.Testing/ConsumerBindingResolver.cs`**
   - Match `dispatchedMessageType` against both `binding.MessageType` and `binding.BatchMessageType`.
3. **`src/ServiceBroker.Net.Testing/Observation/HarnessConsumeObserverFilter.cs`**
   - Detect closed generic `Batch<T>` via `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(...)`.
   - On success or fault:
     - Record the synthetic `Batch<T>` entry using `EmptyPayload` (avoiding invalid JSON serialization of `ConsumeContext<T>`).
     - Record one individual entry per item `T` contained inside the batch.
   - Ensures `harness.Consumed.SelectAsync<Batch<T>>()`, `harness.Consumed.SelectAsync<T>()`, `IConsumerTestHarness<TConsumer>`, `harness.Faulted`, and `harness.DeadLettered` all work out of the box.
4. **`src/ServiceBroker.Net.Testing/Transport/InMemoryBrokerState.cs`**
   - Validate `endpoint.AllowPipelinedBatchDelivery && endpoint.EffectiveInitialCredits > _options.MaxClientCreditsPerStream` -> throw `ServiceBrokerConfigurationException`.
   - Pass `endpoint.EffectiveInitialCredits` into `queue.AttachStream(...)`.
5. **`src/ServiceBroker.Net.Testing/Transport/InMemoryEndpointQueue.cs`**
   - Skip the single-in-flight `_inFlightPartitionKeys` throttle when `_endpoint?.AllowPipelinedBatchDelivery == true` (preserving strict FIFO delivery order).
   - Use `EffectiveInitialCredits` in `CompleteAbandon`.

---

## 2. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/BatchConsumerTestingHarnessTests.cs`** covering:
- `MessageLimit`, `TimeLimit` (deterministic via `ManualTimeProvider`), and `Shutdown` (`StopAsync`) flush modes through `ITestHarness`.
- Both `harness.Consumed.SelectAsync<Batch<T>>()` and `harness.Consumed.SelectAsync<T>()` (plus `IConsumerTestHarness<TConsumer>`).
- Tier 1 immediate retry across the same batch items.
- Tier 2 delayed redelivery and Tier 4 DLQ routing across all items in a failed batch, plus Feature #09 `PublishFaults = true` atomic per-item `Fault<T>`.
- Feature #05 `KillSwitch`, `CircuitBreaker`, and `RateLimit` interop with batch consumers.
- Feature #09 `IReceiveObserver` (per delivery) and `IConsumeObserver` (per batch attempt).
- Mixed-type endpoints (`IConsumer<Batch<A>>` + `IConsumer<B>` on one endpoint).
- Pre-batch corrupt JSON / expired / unhandled / `ExpectsResponse` RPC isolation (bad item settled immediately without delaying valid batch items).
- `PartitionKey` strict FIFO pipelined batch delivery.
- `TestHarnessOptions.MaxClientCreditsPerStream` rejection when `EffectiveInitialCredits` exceeds the configured cap.

---

## 3. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --no-build -o artifacts/pack-wave3` and `dotnet pack src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj --no-build -o artifacts/pack-wave3` (delete immediately after verification).
5. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
