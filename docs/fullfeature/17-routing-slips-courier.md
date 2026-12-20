# 17 — Distributed Routing Slips / Courier (`ServiceBroker.Net.Courier`)

| Field | Value |
| :--- | :--- |
| **Priority** | **#17** (`v3.0` Scale, Isolation & Polyglot) |
| **Estimated Adoption Multiplier** | **5 / 10** — Niche compared to Sagas/Outbox, yet essential for teams migrating MassTransit Courier dynamic multi-step compensating transactions (travel bookings, distributed provisioning pipelines). |
| **Relative Effort** | `L` |
| **Target Projects / Packages** | New packable NuGet `src/ServiceBroker.Net.Courier` (depends on `ServiceBroker.Net.Abstractions` + `ServiceBroker.Net.Client`). |
| **Dependencies** | [`01-in-memory-test-harness.md`](./01-in-memory-test-harness.md), [`09-fault-events-and-lifecycle-observers.md`](./09-fault-events-and-lifecycle-observers.md). |
| **Breaking-Change Risk** | Low (purely additive new package; zero changes to `ServiceBroker.Net.Service`). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

Unlike a central orchestrated Saga (Feature `07`), a **Routing Slip (Courier)** attaches a dynamic **itinerary** directly to the message so each participating service executes its step, records a compensation log, and forwards the slip to the next service — automatically executing **reverse compensation steps** if any downstream activity faults.

ServiceBroker.NET's **atomic consume-and-forward (`FR-047`)** is actually an ideal fit for Routing Slips because forwarding the updated slip to the next activity queue commits atomically with ACKing the completed step!

---

## 2. Architecture & Design

1. **Activity Contracts (`ServiceBroker.Net.Courier`):**
   - `IExecuteActivity<in TArguments>` (forward-only activity, no compensation)
   - `IActivity<in TArguments, in TLog>` (forward `ExecuteAsync` returning `ExecutionResult` with typed compensation log + reverse `CompensateAsync`)
   - `ExecuteContext<TArguments>` (`Completed()`, `Completed<TLog>(log)`, `Faulted(ex)`, `Terminate()`)
   - `CompensateContext<TLog>` (`Compensated()`, `Failed(ex)`)
2. **Routing Slip Document (`RoutingSlip`):**
   - `Guid TrackingNumber`
   - `IReadOnlyList<RoutingSlipActivity>` `Itinerary` (remaining steps: `Name`, `EndpointName`, `ArgumentsJson`)
   - `IReadOnlyList<RoutingSlipActivityLog>` `ActivityLogs` (completed steps in execution order with `ExecutionId`, `CompensationEndpoint`, `DataJson`, `Duration`)
   - `IReadOnlyDictionary<string, JsonElement>` `Variables` (shared mutable bag passed forward)
   - `IReadOnlyList<RoutingSlipException>` `Exceptions`
   - `IReadOnlyList<RoutingSlipSubscription>` `Subscriptions` (optional event endpoints notified on `Completed` / `Faulted` / `ActivityCompleted`)
3. **Atomic Step Forwarding:**
   - Each activity endpoint runs a standard `IConsumer<RoutingSlip>` adapter:
     - On `Completed`: pop head of `Itinerary`, push log onto `ActivityLogs`, call `context.SendAsync` to the next activity's endpoint — committed **atomically** in the broker's SQL `RECEIVE` transaction (`FR-047`)!
     - On `Faulted`: pop top of `ActivityLogs` (most recent compensable step) and forward to its `CompensationEndpoint` with a `RoutingSlipCompensation` message — walking backwards through every completed activity.
     - Empty `Itinerary` → emit `RoutingSlipCompleted`; empty remaining `ActivityLogs` → emit `RoutingSlipFaulted`.
4. **Fluent Builder (`RoutingSlipBuilder`):**
   - `var builder = new RoutingSlipBuilder(Guid.CreateVersion7());`
   - `builder.AddActivity("ReserveInventory", "inventory-execute", new { ... });`
   - `builder.AddActivity("ChargeCard", "payments-execute", new { ... });`
   - `builder.AddVariable("OrderId", orderId);`
   - `await bus.ExecuteAsync(builder.Build(), ct);`

---

## 3. Ordered Implementation Waves

1. **Wave 1 — Routing Slip Document & Builder (`ServiceBroker.Net.Courier`):**
   - Immutable-style DTOs, `RoutingSlipBuilder`, JSON serialization helpers (strictly URN message types, zero CLR `AssemblyQualifiedName`).
2. **Wave 2 — Activity Interfaces & Forward/Compensate Consumers:**
   - `IExecuteActivity<TArgs>`, `IActivity<TArgs, TLog>`, `ExecuteActivityConsumerAdapter`, `CompensateActivityConsumerAdapter`, and `ConfigureActivity<TActivity, TArgs>(...)` endpoint extensions.
3. **Wave 3 — Lifecycle Events & Subscriptions:**
   - `RoutingSlipCompleted`, `RoutingSlipFaulted`, `RoutingSlipActivityCompleted`, `RoutingSlipActivityCompensated`, `RoutingSlipCompensationFailed`.
4. **Wave 4 — Tests & Review:**
   - Unit (`ITestHarness`) + SQL Server E2E test executing a 3-step slip where step 3 faults and steps 2 → 1 compensate in exact reverse order with atomic `FR-047` forwarding.

---

## 4. Risks & Guardrails

- **Envelope Size Growth:** Because `Itinerary` + `ActivityLogs` travel inside `MessageEnvelope`, validate against `MaxMessageSizeBytes` and advise keeping logs compact (IDs/tokens, not full payloads; link Feature `15` `MessageData<T>` for large logs).
- **Idempotent Compensations:** Under at-least-once delivery, `CompensateAsync` MUST be idempotent (keyed by `ExecutionId`).
- **Compensation Failure Handling:** Dead-letter failed compensations with full `TrackingNumber` + `ActivityName` diagnostics and emit `RoutingSlipCompensationFailed` rather than silently stopping rollback.

---

## 5. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit (`ITestHarness`)** | 3-step happy path, variables propagation, `Terminate()` stops remaining steps cleanly, step 3 fault triggers step 2 → step 1 compensation in reverse order, execute-only activity skipped during compensation, compensation failure emits `RoutingSlipCompensationFailed`. |
| **Integration (SQL Server)** | Process kill mid-step-2 never drops or duplicates the routing slip thanks to atomic consume-and-forward. |
