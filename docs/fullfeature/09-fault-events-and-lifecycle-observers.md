# 09 — Automatic `Fault<T>` Event Publishing & Lifecycle Observers [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented and verified (`docs/fullfeature/9/README.md`). |
| **Priority** | **#9** (`v2.2` Security & Core Parity) |
| **Estimated Adoption Multiplier** | **7.5 / 10** — Standard MassTransit observability & error-handling pattern (`IConsumer<Fault<SubmitOrder>>`, alerting hooks, custom telemetry/audit observers). |
| **Relative Effort** | `S–M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client` (optional server-side poison-fault event emission in `ServiceBroker.Net.Service`). |
| **Dependencies** | None (used by [`13-job-consumers.md`](./13-job-consumers.md) and [`17-routing-slips-courier.md`](./17-routing-slips-courier.md)). |
| **Breaking-Change Risk** | Low (strictly additive interfaces, opt-in `PublishFaults` policy). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

In MassTransit, whenever a consumer exhausts retries and faults, teams commonly react asynchronously by subscribing to **`Fault<TMessage>`** (e.g., marking an order `Failed` in a read model, sending a Slack/PagerDuty alert, or triggering a compensating action). Today, ServiceBroker.NET:
- Sends `RequestFaultPayload` back only for Request/Response calls (`IRequestClient<T>`),
- Dead-letters failing non-RPC messages silently without publishing a `Fault<T>` event,
- Lacks `IBusObserver`, `IConsumeObserver`, `IReceiveObserver`, `ISendObserver`, and `IPublishObserver` lifecycle hooks.

---

## 2. Architecture & Design

### 2.1 `Fault<TMessage>` Contract & URN Mapping
- Define `Fault<TMessage>` (`ServiceBroker.Net.Messaging`) carrying:
  - `Guid FaultId`, `Guid? FaultedMessageId`, `DateTimeOffset Timestamp`
  - `TMessage Message`
  - `IReadOnlyList<FaultExceptionInfo> Exceptions` (sanitized message, exception type, optional stack trace gated by `IncludeStackTraceInDeadLetters`)
  - `FaultHostInfo Host` (application name, instance ID, machine name)
- Derive a deterministic URN message type for `Fault<T>` inside `DefaultMessageTypeNameFormatter` (e.g., `urn:message:fault:<inner-urn-slug>:v1`) so **any** subscriber implementing `IConsumer<Fault<SubmitOrder>>` automatically registers the matching SQL subscription!

### 2.2 Transactional `Fault<T>` Emission
- Add `bool PublishFaults { get; set; }` (default `false` for backward compatibility, or opt-in per endpoint via `ep.PublishFaults = true` / global configurator).
- When a delivery transitions to terminal `NACK_ACTION_DEAD_LETTER` (after Tier 1 + Tier 2 retries are exhausted), emit the `Fault<T>` envelope via the broker's multicast publisher — ideally **piggybacked atomically** on `DeliveryNack` (`repeated OutgoingMessage fault_publishes` additive field in `broker.proto`) or dispatched safely by `DeadLetterRouter` inside the same SQL transaction that writes to `[sb].[q_{endpoint}_dlq]`!
- Guard against fault loops: never publish `Fault<Fault<T>>` when a `Fault<T>` consumer itself fails.

### 2.3 Lifecycle Observers
Add lightweight async observer interfaces in `ServiceBroker.Net.Messaging`:
- `IBusObserver` (`PreStart`, `PostStart`, `StartFaulted`, `PreStop`, `PostStop`, `StopFaulted`)
- `IReceiveObserver` (`PreReceive`, `PostReceive`, `ReceiveFault`)
- `IConsumeObserver` (`PreConsume<T>`, `PostConsume<T>`, `ConsumeFault<T>`)
- `ISendObserver` (`PreSend<T>`, `PostSend<T>`, `SendFault<T>`)
- `IPublishObserver` (`PrePublish<T>`, `PostPublish<T>`, `PublishFault<T>`)

Observer exceptions MUST be caught and logged without breaking the primary message delivery/send pipeline.

---

## 3. Ordered Implementation Waves

1. **Wave 1 — `Abstractions` Contracts:**
   - Add `Fault<TMessage>`, `FaultEnvelope<TMessage>`, `FaultExceptionInfo`, `FaultHostInfo`, and all 5 observer interfaces (one type per file, `RCS1060`).
   - Update `DefaultMessageTypeNameFormatter` (or add fault URN helper) with tests verifying stable deterministic URNs.
2. **Wave 2 — Client Observer Hooks:**
   - Add `Connect*Observer` / DI registration extension methods on `IServiceBrokerClientConfigurator` (using extension methods to keep existing public interfaces binary-compatible!).
   - Invoke observers inside `OutgoingMessagePipeline`, `MessageDispatcher`, and `ServiceBrokerClientHostedService`.
3. **Wave 3 — `Fault<T>` Publication on Terminal DLQ:**
   - Emit `Fault<T>` envelope on terminal failure when `PublishFaults` is enabled, suppressing recursive `Fault<Fault<T>>`.
   - Optionally add additive `repeated OutgoingMessage fault_publishes = 11;` on `DeliveryNack` in `broker.proto` so DLQ write + `Fault<T>` multicast commit in one SQL transaction.
4. **Wave 4 — Tests & Review:**
   - Unit + integration tests verifying `IConsumer<Fault<SubmitOrder>>` receives the fault, fault-of-fault suppression, stack-trace redaction, and observer isolation when an observer throws.

---

## 4. Risks & Guardrails

- **Payload Redaction:** Respect `IncludeStackTraceInDeadLetters` and `IncludeExceptionDetailsInFaults` so stack traces/secrets are never leaked onto a `Fault<T>` topic by default.
- **Fault Storm Prevention:** Never emit `Fault<Fault<T>>` if a `Fault<T>` consumer fails; dead-letter directly.
- **Atomic DLQ + Fault:** Piggybacking `fault_publishes` on `DeliveryNack` guarantees a message is never dead-lettered without its `Fault<T>` event (and never publishes a bogus `Fault<T>` if the transaction rolls back).

---

## 5. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Stable fault URN generation, observer invocation order (`Pre` → `Post` / `Fault`), throwing observer does not break delivery, `Fault<Fault<T>>` suppression, stack-trace omission by default. |
| **Integration (SQL Server)** | Consumer throwing after retries writes to DLQ AND delivers `Fault<SubmitOrder>` to a subscribed `IConsumer<Fault<SubmitOrder>>` in the same transaction; rollback leaves neither DLQ entry nor fault event. |
