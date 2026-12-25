# Wave 2 — Client Lifecycle Observers & Dynamic Bus Connection

## Goal

Expose dynamic runtime observer connection methods on `IBus`, add fluent `Add*Observer<TObserver>()` registrations on `IServiceBrokerClientConfigurator`, build the lock-free, circular-DI-free `BrokerObserverRegistry` + `BrokerObserverHub`, add structured client log event IDs (`6001`–`6004`), and wire all 5 lifecycle observers (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`) across `ServiceBrokerClientHostedService`, `MessageDispatcher`, and `OutgoingMessagePipeline`.

---

## Files to Create (3)

### 1. `src/ServiceBroker.Net.Client/Runtime/BrokerObserverRegistry.cs`
Thread-safe dynamic observer container with **zero** DI observer constructor dependencies (safe to inject directly into `ClientBus` without creating circular DI graphs when user observers inject `IBus`):
- Stores dynamically connected observers for all 5 kinds (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`).
- `ConnectBusObserver` / `ConnectReceiveObserver` / `ConnectConsumeObserver` / `ConnectSendObserver` / `ConnectPublishObserver` validate non-null, append in FIFO order under lock, bump a version counter / notify snapshot rebuild, and return an idempotent, thread-safe `IDisposable` handle.
- Exposes snapshot retrieval methods (`GetDynamicBusObservers()`, etc.) consumed by `BrokerObserverHub`.

### 2. `src/ServiceBroker.Net.Client/Runtime/BrokerObserverHub.cs`
`Singleton` dispatcher combining DI-registered observers and dynamic `BrokerObserverRegistry` observers:
- Lazily resolves `IEnumerable<IBusObserver>`, `IEnumerable<IReceiveObserver>`, `IEnumerable<IConsumeObserver>`, `IEnumerable<ISendObserver>`, and `IEnumerable<IPublishObserver>` **once** from root `IServiceProvider` on first dispatch (never during constructor injection -> eliminates circular DI).
- Caches immutable `T[]` snapshots updated via `Volatile.Write` whenever `BrokerObserverRegistry` version changes; reads via `Volatile.Read` (`if (snapshot.Length == 0) return Task.CompletedTask;` — zero allocations when no observers are attached).
- Wraps **every** individual observer callback in `try / catch (Exception ex) when (ex is not OutOfMemoryException)`:
  - Scrubs exception message via `SensitiveDataRedactor.ScrubSecrets`.
  - Logs structured warning `ClientLogEventIds.ObserverCallbackFaulted` (`EventId 6004`).
  - Increments `ServiceBrokerMetrics.RecordObserverError(observerKind)` with bounded `ServiceBrokerDiagnostics.ObserverKinds.*`.
  - Never breaks primary messaging or skips subsequent observers (even if an observer throws `TaskCanceledException`).
- Exposes typed async dispatch methods for all 5 observer contracts (`PreStartAsync`/`PostStartAsync`/`StartFaultedAsync`/`PreStopAsync`/`PostStopAsync`/`StopFaultedAsync`, `PreReceiveAsync`/`PostReceiveAsync`/`ReceiveFaultAsync`, `PreConsumeAsync<T>`/`PostConsumeAsync<T>`/`ConsumeFaultAsync<T>`, `PreSendAsync<T>`/`PostSendAsync<T>`/`SendFaultAsync<T>`, `PrePublishAsync<T>`/`PostPublishAsync<T>`/`PublishFaultAsync<T>`).

### 3. `src/ServiceBroker.Net.Tests/Unit/ClientLifecycleObserversUnitTests.cs`
Deterministic unit tests covering:
- Exact `Pre` -> `Post` (success) and `Pre` -> `Fault` (failure) ordering across all 5 observers.
- Multi-observer FIFO ordering combining DI-registered (`Add*Observer<T>()`, raw `services.AddSingleton<I*Observer, ...>()`) and dynamic (`bus.Connect*Observer(...)`).
- Idempotent, thread-safe `IDisposable` disconnect stops further callbacks.
- Throwing observer isolation (regular exception and internal `TaskCanceledException`): subsequent observers still run, primary message succeeds, `EventId 6004` logged with scrubbed secret, `servicebroker.observers.errors` incremented with correct `servicebroker.observer.kind`.
- Observer injecting `IBus` in its constructor resolves cleanly with zero circular DI exceptions.
- Batch `SendBatchAsync` / `PublishBatchAsync`: `Pre*` per item, `Post*` per item on success, `*Fault` per prepared item on transport exception, zero callbacks on empty batch.
- `IReceiveObserver` fires **once** per broker delivery (with `Elapsed` populated) while `IConsumeObserver` fires **once per consumer attempt** including Tier 1 retries.
- Envelope deserialization failure invokes `IReceiveObserver.ReceiveFaultAsync` with `Envelope == null`.
- Host shutdown cancellation does NOT emit `ReceiveFaultAsync` or `ConsumeFaultAsync`.
- Zero-endpoint (send-only) client still invokes `IBusObserver` `PreStart`/`PostStart`/`PreStop`/`PostStop`.
- `SendContext.DestinationEndpoint` is populated for sends and requests.

---

## Files to Modify (9 + Test Doubles Check)

1. [`src/ServiceBroker.Net.Abstractions/Messaging/IBus.cs`](../../../src/ServiceBroker.Net.Abstractions/Messaging/IBus.cs)
   - Add:
     - `IDisposable ConnectBusObserver(IBusObserver observer);`
     - `IDisposable ConnectReceiveObserver(IReceiveObserver observer);`
     - `IDisposable ConnectConsumeObserver(IConsumeObserver observer);`
     - `IDisposable ConnectSendObserver(ISendObserver observer);`
     - `IDisposable ConnectPublishObserver(IPublishObserver observer);`
2. [`src/ServiceBroker.Net.Client/Resilience/ClientLogEventIds.cs`](../../../src/ServiceBroker.Net.Client/Resilience/ClientLogEventIds.cs)
   - Add `FaultEventPublished = 6001`, `FaultEventBuildFailed = 6002`, `FaultOfFaultSuppressed = 6003`, `ObserverCallbackFaulted = 6004`.
3. [`src/ServiceBroker.Net.Client/Configuration/IServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/IServiceBrokerClientConfigurator.cs)
   - Add fluent `AddBusObserver<TObserver>()`, `AddReceiveObserver<TObserver>()`, `AddConsumeObserver<TObserver>()`, `AddSendObserver<TObserver>()`, `AddPublishObserver<TObserver>()` with appropriate generic constraints.
4. [`src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs)
   - Implement the 5 `Add*Observer<TObserver>()` methods using `services.TryAddEnumerable(ServiceDescriptor.Singleton<I*Observer, TObserver>())` (deduplicating repeated registrations).
5. [`src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs)
   - Register `BrokerObserverRegistry` and `BrokerObserverHub` as `Singleton`.
6. [`src/ServiceBroker.Net.Client/Runtime/ClientBus.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ClientBus.cs)
   - Inject `BrokerObserverRegistry` and implement all 5 `Connect*Observer` methods.
7. [`src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs)
   - Wire `IBusObserver`: `PreStartAsync` before start, `PostStartAsync` after start (including 0-endpoint send-only clients), `StartFaultedAsync` on startup exception (rethrow original), `PreStopAsync` before stop, `PostStopAsync` after stop, `StopFaultedAsync` on shutdown exception (rethrow original).
8. [`src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs`](../../../src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs)
   - Wire `IReceiveObserver` once per broker delivery using `ReceiveContext` (capturing `Elapsed` via `TimeProvider.GetTimestamp()` / `GetElapsedTime`, invoking `ReceiveFaultAsync` on envelope deserialization failure or unhandled exception, skipping fault on host shutdown cancellation).
   - Wire `IConsumeObserver` once per consumer execution attempt (including Tier 1 immediate retries; skipping `ConsumeFaultAsync` on host shutdown cancellation).
9. [`src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs`](../../../src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs)
   - Populate `SendContext.DestinationEndpoint` for sends and requests.
   - Wire `ISendObserver` and `IPublishObserver` across single and batch `Send`/`Publish`, scheduled send/publish, `Request`, and `Respond` (handling empty batches with zero callbacks and batch transport exceptions with `*Fault` callbacks for all prepared items).
10. **Test doubles check:** Search `src/ServiceBroker.Net.Tests/` for any custom `IBus` implementations and update them with the 5 `Connect*Observer` methods.

### Exact Invocation Ordering Reference
| Operation | Success Order | Failure Order |
| :--- | :--- | :--- |
| Bus start | `PreStart` -> start endpoints -> `PostStart` | `PreStart` -> exception -> `StartFaulted` (rethrow) |
| Bus stop | `PreStop` -> stop/drain endpoints -> `PostStop` | `PreStop` -> exception -> `StopFaulted` (rethrow) |
| Receive delivery | `PreReceive` -> deserialize -> consume(s) -> `PostReceive` | `PreReceive` -> exception -> `ReceiveFault` (no fault on shutdown cancel) |
| Consume attempt | `PreConsume` -> consumer/filters -> `PostConsume` | `PreConsume` -> exception -> `ConsumeFault` (no fault on shutdown cancel) |
| Send / Request / Respond | `PreSend` -> send filters -> transport -> `PostSend` | `PreSend` -> exception -> `SendFault` (rethrow) |
| Publish | `PrePublish` -> publish filters -> transport -> `PostPublish` | `PrePublish` -> exception -> `PublishFault` (rethrow) |

---

## Deterministic Gate (Wave 2)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
