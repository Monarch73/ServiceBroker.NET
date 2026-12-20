# 01 — In-Memory Test Harness (`ServiceBroker.Net.Testing` / `ITestHarness`) [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented in [`src/ServiceBroker.Net.Testing`](../../src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj) (see execution plan [`docs/plans/feature01-in-memory-test-harness/`](../plans/feature01-in-memory-test-harness/README.md)). |
| **Priority** | **#1** (`v2.1` Adoption Essentials) |
| **Estimated Adoption Multiplier** | **10 / 10** — Eliminates Docker/SQL Server friction for every consumer/publisher unit test suite; matches MassTransit's #1 everyday developer productivity feature (`AddMassTransitTestHarness`). |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | New packable NuGet `src/ServiceBroker.Net.Testing` (depends on `ServiceBroker.Net.Client` + `ServiceBroker.Net.Abstractions`). |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (purely additive new package; reuses existing `IBrokerGrpcTransport` seam). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

Today, teams adopting ServiceBroker.NET have two testing options:
1. Hand-rolling mocks around `IBus`, `ISendEndpoint`, and `ConsumeContext<T>` (which bypasses serialization, URN resolution, middleware filters, upcasters, immediate retries, and `ConsumeContext` buffering).
2. Spinning up Docker-backed `ServiceBroker.Net.Service` + SQL Server + `ServiceBroker.Net.TestBench` (accurate for E2E, too slow for tight inner-loop unit tests or CI runners without Docker).

MassTransit's `AddMassTransitTestHarness()` lets application developers run the *real* client pipeline, DI scopes, filters, retries, and consumers completely in-memory in milliseconds.

---

## 2. Architecture & Design

Introduce a new packable library **`ServiceBroker.Net.Testing`** that plugs an **`InMemoryBrokerGrpcTransport`** directly into `ServiceBroker.Net.Client`'s existing `IBrokerGrpcTransport` singleton seam (`TryAddSingleton<IBrokerGrpcTransport>` in [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs)).

### Key Architectural Properties
- **Zero Duplicate Pipeline Logic:** Every `SendAsync`, `SendBatchAsync`, `PublishAsync`, `Request`, `ConsumeStream` credit grant, heartbeat, `ACK`, `NACK`, retry, upcaster, and filter runs through the **real** `ServiceBroker.Net.Client` runtime (`OutgoingMessagePipeline`, `MessageDispatcher`, `DeliveryExecutionCoordinator`, `ConsumeStreamWorker`).
- **In-Memory Broker Core:** `InMemoryBrokerState` stores:
  - Per-endpoint `Channel<InMemoryDelivery>` queues + DLQs,
  - Registered endpoints & message-type URN subscriptions (mirroring `SubscriptionRegistry` hierarchy matching),
  - Atomic commit of `ACK` downstream sends/publishes/responses (mirroring `FR-047`),
  - Delayed redelivery timer queue driven by **`TimeProvider`** (supports `FakeTimeProvider` for instant deterministic retry/timeout testing).
- **Awaitable Probe Lists:** `ITestHarness` exposes thread-safe, `await`-able observation collections (`Sent`, `Published`, `Consumed`, `Faulted`, `DeadLettered`, `GetConsumerHarness<TConsumer>()`) with configurable inactivity timeouts and `Any<T>(predicate)` / `SelectAsync<T>()`.
- **Zero SQL / Docker / Socket Dependencies:** Runs identically on Windows, Linux, and macOS in `< 50 ms` per test.

---

## 3. Public API Design

Namespace: `ServiceBroker.Net.Testing`

- `IServiceCollection AddServiceBrokerTestHarness(this IServiceCollection services, Action<IServiceBrokerClientConfigurator>? configure = null, Action<TestHarnessOptions>? configureHarness = null)`
- `interface ITestHarness`
  - `IBus Bus { get; }`
  - `ISentMessageList Sent { get; }`
  - `IPublishedMessageList Published { get; }`
  - `IConsumedMessageList Consumed { get; }`
  - `IFaultedMessageList Faulted { get; }`
  - `IDeadLetteredMessageList DeadLettered { get; }`
  - `Task StartAsync(CancellationToken ct = default)` / `Task StopAsync(CancellationToken ct = default)`
  - `IConsumerTestHarness<TConsumer> GetConsumerHarness<TConsumer>() where TConsumer : class`
  - `Task<IRequestClient<TRequest>> CreateRequestClientAsync<TRequest>(...)` (or synchronous `CreateRequestClient<TRequest>`)
  - `TimeProvider TimeProvider { get; }`
- `sealed class TestHarnessOptions`
  - `TimeSpan TestTimeout { get; set; } = TimeSpan.FromSeconds(5)`
  - `TimeSpan TestInactivityTimeout { get; set; } = TimeSpan.FromMilliseconds(500)`
  - `bool EnforceMaxMessageSize { get; set; } = true`
  - `bool SimulatePoisonGuard { get; set; } = true`
  - `int DefaultPoisonRollbackThreshold { get; set; } = 3`

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Project Scaffold & In-Memory Transport Core:**
   - Add `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj` (`IsPackable=true`, `EnablePackageValidation=true`, `GenerateDocumentationFile=true`, `README.md`) to `ServiceBroker.Net.slnx`.
   - Implement `InMemoryBrokerState`, `InMemoryEndpointQueue`, `InMemoryConsumeStream`, and `InMemoryBrokerGrpcTransport : IBrokerGrpcTransport`.
2. **Wave 2 — Probe Lists & `ITestHarness` Facade:**
   - Implement `SentMessageList`, `PublishedMessageList`, `ConsumedMessageList`, `FaultedMessageList`, `DeadLetteredMessageList`, `ConsumerTestHarness<TConsumer>`, and `ServiceBrokerTestHarness`.
   - Wire `AddServiceBrokerTestHarness(...)` ensuring clean override of `IBrokerGrpcTransport` without fighting `AddServiceBrokerClient(...)` registration order.
3. **Wave 3 — Deterministic Virtual Time & Error/DLQ Parity:**
   - Support `TimeProvider` (including `FakeTimeProvider`) for delayed redeliveries, delivery lease expiry, and request timeouts.
   - Simulate `PoisonMessageGuard` quarantine and `DeadLetterEnvelope` capture.
4. **Wave 4 — Docs, Sample Tests & Packaging Gate:**
   - Add package `README.md`, unit tests covering every messaging pattern, `dotnet pack --no-build` verification, and dual read-only review.

---

## 5. Risks & Guardrails

- **Behavioral Drift vs. Real Service:** Keep `InMemoryBrokerState` strictly faithful to `MessageEnvelope` serialization, URN matching, and atomic `ACK` settlement. Document differences clearly (e.g., SQL conversation-group lock semantics and `sys.transmission_queue` errors require `TestCategory=Integration`).
- **DI Registration Order:** Ensure `AddServiceBrokerTestHarness` registers `InMemoryBrokerGrpcTransport` *before* `AddServiceBrokerClient` calls `TryAddSingleton<IBrokerGrpcTransport>`, or explicitly replaces the descriptor.
- **No Test Package Leakage:** Never reference `ServiceBroker.Net.Service` or `Microsoft.Data.SqlClient` from `ServiceBroker.Net.Testing`.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit (`ServiceBroker.Net.Tests`)** | Send/SendBatch, Publish/polymorphic URN fan-out, Request/Response + discriminated dual replies + fault replies, atomic consume-and-forward rollback on exception, Tier 1 immediate retry, Tier 2 delayed redelivery with virtual `TimeProvider`, unhandled/expired policies, DLQ capture, middleware filter ordering, and `AddServiceBrokerTestHarness` lifecycle/disposal. |
| **Pack Gate** | `dotnet pack src/ServiceBroker.Net.Testing --no-build` produces `.nupkg` + `.snupkg` with `README.md` and XML docs. |
| **Architecture Guard** | Verify zero `Microsoft.Data.SqlClient` / `ServiceBroker.Net.Service` references in `ServiceBroker.Net.Testing`. |
