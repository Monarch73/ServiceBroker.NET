# [DONE] 07 — Sagas & State Machines (`ServiceBroker.Net.Sagas`)

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented across Waves 1–7 ([Execution Plan](./7/README.md)). |
| **Priority** | **#7** (`v2.3` Workflows & Advanced Routing) |
| **Estimated Adoption Multiplier** | **8 / 10** — Major migration blocker for teams using MassTransit `MassTransitStateMachine<T>` for order fulfillment, payment orchestration, or timeout-driven business workflows. |
| **Relative Effort** | `XL` |
| **Target Projects / Packages** | New packable NuGets: `src/ServiceBroker.Net.Sagas` (core state machine + in-memory repository) and saga repository extensions in `src/ServiceBroker.Net.EntityFrameworkCore`. |
| **Dependencies** | [`01-in-memory-test-harness.md`](./01-in-memory-test-harness.md), [`02-transactional-outbox-and-inbox.md`](./02-transactional-outbox-and-inbox.md), [`03-message-scheduling.md`](./03-message-scheduling.md). |
| **Breaking-Change Risk** | Low (purely additive new package + optional EF Core extensions; zero changes to `ServiceBroker.Net.Service`). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

Per [`docs/spec/00-project-overview.md`](../spec/00-project-overview.md), v2.0 explicitly deferred state-machine sagas. Many enterprise MassTransit applications rely heavily on `MassTransitStateMachine<TSagaState>` to coordinate multi-step event flows, track current state, handle out-of-order events, and expire stale workflows with scheduled timeouts.

---

## 2. Architecture & Design

Build a focused, strongly typed, zero-reflection-magic (compile-time generic) state machine engine in **`ServiceBroker.Net.Sagas`** that compiles down to standard `IConsumer<TEvent>` handlers on `ServiceBroker.Net.Client`:

### Core Primitives
- **`ISagaState`:** `Guid CorrelationId { get; set; }`, `string CurrentState { get; set; }`, `int Version { get; set; }` (optimistic concurrency token).
- **`ServiceBrokerStateMachine<TState>`:** Clean fluent DSL:
  - `InstanceState(x => x.CurrentState)`
  - `Event<TMessage>(x => x.OrderSubmitted, e => e.CorrelateById(ctx => ctx.Message.OrderId))`
  - `Schedule<TMessage>(x => x.PaymentTimeout, t => { t.Delay = TimeSpan.FromMinutes(15); t.Received = ... })` (delegates directly to Feature `03` `IMessageScheduler`!)
  - `Initially(When(OrderSubmitted).Then(...).Publish(...).Schedule(PaymentTimeout, ...).TransitionTo(AwaitingPayment))`
  - `During(AwaitingPayment, When(PaymentCaptured).Unschedule(PaymentTimeout).TransitionTo(Completed).Finalize())`
  - `DuringAny(...)`, `WhenEnter(...)`, `WhenLeave(...)`, `SetCompletedWhenFinalized()`
- **Saga Repository (`ISagaRepository<TState>`):**
  - `InMemorySagaRepository<TState>` (ships in `ServiceBroker.Net.Sagas`, great with `ITestHarness`).
  - `EntityFrameworkSagaRepository<TState, TDbContext>` (ships in `ServiceBroker.Net.EntityFrameworkCore`, commits saga state + outgoing Outbox rows atomically in one domain DB transaction!).
- **Concurrency & Ordering:**
  - Combine optimistic concurrency (`Version` / `RowVersion`) with automatic retry-on-concurrency-conflict, **and** recommend `PartitionKey = CorrelationId.ToString()` on producers for FIFO per-saga delivery via SQL Service Broker conversation groups.

---

## 3. Public API Example

```csharp
public sealed class OrderState : ISagaState
{
    public Guid CorrelationId { get; set; }
    public string CurrentState { get; set; } = string.Empty;
    public int Version { get; set; }
    public Guid? PaymentTimeoutTokenId { get; set; }
    public decimal TotalAmount { get; set; }
}

public sealed class OrderStateMachine : ServiceBrokerStateMachine<OrderState>
{
    public SagaState AwaitingPayment { get; private set; } = null!;
    public SagaState Paid { get; private set; } = null!;
    public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;
    public SagaEvent<PaymentReceived> PaymentReceived { get; private set; } = null!;
    public SagaSchedule<OrderState, PaymentExpired> PaymentTimeout { get; private set; } = null!;

    public OrderStateMachine()
    {
        InstanceState(x => x.CurrentState);
        Event(() => OrderSubmitted, x => x.CorrelateById(c => c.Message.OrderId));
        Event(() => PaymentReceived, x => x.CorrelateById(c => c.Message.OrderId));
        Schedule(() => PaymentTimeout, x => x.PaymentTimeoutTokenId, s => s.Delay = TimeSpan.FromMinutes(15));

        Initially(
            When(OrderSubmitted)
                .Then(ctx => ctx.Saga.TotalAmount = ctx.Message.Total)
                .Schedule(PaymentTimeout, ctx => new PaymentExpired(ctx.Saga.CorrelationId))
                .TransitionTo(AwaitingPayment));

        During(AwaitingPayment,
            When(PaymentReceived)
                .Unschedule(PaymentTimeout)
                .TransitionTo(Paid)
                .Finalize());
    }
}
```

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Core Model & DSL (`ServiceBroker.Net.Sagas`):**
   - `ISagaState`, `SagaState`, `SagaEvent<T>`, `BehaviorContext<TState, TMessage>`, `ServiceBrokerStateMachine<TState>`, fluent activity pipeline (`Then`, `ThenAsync`, `Send`, `Publish`, `Respond`, `TransitionTo`, `Finalize`).
2. **Wave 2 — Runtime Adapter & In-Memory Repository:**
   - `SagaMessageDispatcher<TState>` bridging events into `IReceiveEndpointConfigurator` as standard consumers, handling `MissingInstance` policies (`InsertOnInitial`, `Fault`, `Discard`, `Execute`).
   - `InMemorySagaRepository<TState>` with per-`CorrelationId` locking.
3. **Wave 3 — Scheduling & EF Core Persistence:**
   - Wire `Schedule(...)` / `Unschedule(...)` to `IMessageScheduler` (Feature `03`).
   - Add `EntityFrameworkSagaRepository<TState, TDbContext>` inside `ServiceBroker.Net.EntityFrameworkCore` integrating cleanly with Outbox/Inbox (Feature `02`).
4. **Wave 4 — `ITestHarness` Integration & Review:**
   - Add `GetSagaStateMachineHarness<TMachine, TState>()` helper assertions (`Exists`, `Created`, `ContainsInState`, `Consumed`).
   - Full unit + SQL Server concurrency integration tests + packaging + dual read-only review.

---

## 5. Risks & Guardrails

- **Out-of-Order Events & Race Conditions:** Support `ConcurrencyMode.Optimistic` (retry loop with bounded jitter) and `ConcurrencyMode.Pessimistic` (`UPDLOCK`/`FOR UPDATE`), plus document `PartitionKey = CorrelationId` to leverage SQL Server Service Broker's native conversation-group serialization.
- **No Unbounded State Table Growth:** `SetCompletedWhenFinalized()` deletes finalized rows (or flags for retention cleanup).
- **Avoid Heavy Expression Magic:** Keep correlation selectors strongly typed `Func<>` / `Expression<Func<>>` compatible with EF Core query translation without dynamic `Reflection.Emit`.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit (`ITestHarness`)** | Initial creation, multi-step transition, `WhenEnter`/`WhenLeave`, `Finalize` removal, missing-instance policies, schedule + unschedule on virtual `TimeProvider`, unhandled event behavior. |
| **Integration (SQL Server)** | Concurrent duplicate/competing events for same `CorrelationId` resolve cleanly under optimistic concurrency without lost updates; saga state + Outbox event commit atomically; scheduled timeout fires after restart. |
