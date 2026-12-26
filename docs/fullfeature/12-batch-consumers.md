# 12 — Batch Consumers (`IConsumer<Batch<T>>`) [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented and verified (`docs/fullfeature/12/README.md`). |
| **Priority** | **#12** (`v2.3` Workflows & Advanced Routing) |
| **Estimated Adoption Multiplier** | **7 / 10** — High-value throughput optimization for analytics ingestion, bulk DB inserts, search indexing, and outbound batch APIs. |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client` (zero changes required in `ServiceBroker.Net.Service`). |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (purely additive interfaces and extension methods). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

Today, `ReceiveBatchSize` optimizes *SQL Server `RECEIVE`* throughput, yet `ServiceBroker.Net.Client` always invokes `IConsumer<T>.ConsumeAsync(ConsumeContext<T>)` **one message at a time**. Developers performing bulk database inserts (`SqlBulkCopy`, `AddRange`), Elasticsearch bulk indexing, or batched HTTP uploads currently have to build fragile manual buffering queues (risking lost messages on crash).

---

## 2. Architecture & Design

Build a client-side **`BatchDeliveryCollector<TMessage>`** sitting cleanly between `ConsumeStreamWorker` and `MessageDispatcher` — preserving full broker-held transactional durability:

1. **Collection Policy (`BatchOptions`):**
   - `MessageLimit` (default `100`, must be `<= ConcurrencyLimit` or auto-raise gRPC credits to cover `MessageLimit`!)
   - `TimeLimit` (default `TimeSpan.FromSeconds(1)`)
   - `ConcurrencyLimit` (number of concurrent `IConsumer<Batch<T>>` invocations, default `1`)
2. **Lease Safety While Buffering:**
   - Every buffered delivery stays registered with [`DeliveryLeaseHeartbeater`](../../src/ServiceBroker.Net.Client/Runtime/DeliveryLeaseHeartbeater.cs) so messages waiting up to `TimeLimit` never expire their broker delivery lease.
3. **Flush Triggers:**
   - Buffer reaches `MessageLimit`, **OR**
   - `TimeLimit` expires (driven by `TimeProvider` for deterministic tests), **OR**
   - Host begins graceful shutdown (`DrainRequest` / `SIGTERM`).
4. **Settlement Semantics:**
   - **Success:** Every delivery in the batch sends `DeliveryAck`. Downstream `context.SendAsync` / `context.PublishAsync` called on the batch context attach to the batch's primary settlement frame (or configurable per-item / group commit).
   - **Failure:** Apply Tier 1 immediate retry across the batch; on terminal failure, send `DeliveryNack` for every message in the batch (respecting Tier 2 delayed redelivery and DLQ policies).

---

## 3. Public API Design

Namespace: `ServiceBroker.Net.Messaging` (`Abstractions`)
- `public interface Batch<out TMessage> : IReadOnlyList<ConsumeContext<TMessage>> where TMessage : class`
  - `DateTimeOffset FirstMessageReceived { get; }`
  - `DateTimeOffset LastMessageReceived { get; }`
  - `BatchCompletionMode Mode { get; }` (`MessageLimit`, `TimeLimit`, `Shutdown`)
- `public sealed class BatchOptions`
  - `int MessageLimit { get; set; } = 100;`
  - `TimeSpan TimeLimit { get; set; } = TimeSpan.FromSeconds(1);`
  - `int ConcurrencyLimit { get; set; } = 1;`

Extension method on `IReceiveEndpointConfigurator` (`Client`):
- `ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null) where TConsumer : class, IConsumer<Batch<TMessage>> where TMessage : class`

---

## 4. Ordered Implementation Waves

1. **Wave 1 — `Abstractions` Types:**
   - Add `Batch<TMessage>`, `BatchCompletionMode`, and `BatchOptions` (one type per file, XML docs).
2. **Wave 2 — `BatchDeliveryCollector<TMessage>` & Credit Sizing (`Client`):**
   - Implement collector using `TimeProvider`, shutdown flush hook, and `DeliveryLeaseHeartbeater` integration.
   - Ensure `ConsumeStreamInit.initial_credits` is at least `max(ep.ConcurrencyLimit, batchOptions.MessageLimit * batchOptions.ConcurrencyLimit)` — **and** fits within server `MaxClientCreditsPerStream`!
3. **Wave 3 — Configurator Wiring & Settlement:**
   - Add `ConfigureBatchConsumer<TConsumer, TMessage>(...)` extension and wire batch `ACK`/`NACK` settlement (plus OpenTelemetry batch link spans covering every `MessageId` in the batch).
4. **Wave 4 — Tests & Review:**
   - Unit tests with `FakeTimeProvider` (`MessageLimit` flush, `TimeLimit` flush, shutdown flush, retry/NACK all items).
   - Integration test verifying 500 messages processed in batches of 50 with SQL transaction durability.

---

## 5. Risks & Guardrails

- **Credit Deadlock Trap:** If `ConcurrencyLimit = 10` and `MessageLimit = 100`, the stream would deadlock forever waiting for message #11 unless `initial_credits >= MessageLimit` (validate against `MaxClientCreditsPerStream` or document raising it).
- **Transaction Log Hold Time:** Document that holding 100 broker-side SQL `RECEIVE` transactions open concurrently consumes 100 SQL receive worker slots up to `MaxTotalSqlReceiveWorkers` and `TimeLimit` should stay short (`<= 5s`).
- **Per-Item Cancellation:** Cancel the batch token cleanly only when shutdown exceeds grace timeout.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Flush on `MessageLimit`, flush on `TimeLimit` via `FakeTimeProvider`, flush on graceful shutdown, retry on batch throw, `NACK` all items on terminal failure, credit window validation error when `MessageLimit > MaxClientCreditsPerStream`. |
| **Integration (SQL Server)** | 200 messages dispatched in batches of 25 (8 invocations); killed consumer mid-batch leaves zero committed message loss; partial tail flushes on `TimeLimit`. |
