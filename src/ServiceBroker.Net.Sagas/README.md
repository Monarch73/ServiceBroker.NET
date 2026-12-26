# ServiceBroker.Net.Sagas

Strongly typed, compile-time-generic **saga and state machine engine** for [**ServiceBroker.NET**](../../README.md)—with zero `Reflection.Emit`, built-in scheduling and stale-timeout protection, in-memory persistence, transactional EF Core integration, and zero-Docker `ITestHarness` support.

## Overview

`ServiceBroker.Net.Sagas` compiles declarative state machines (`ServiceBrokerStateMachine<TState>`) into standard `IConsumer<TMessage>` adapters running directly on [`ServiceBroker.Net.Client`](../ServiceBroker.Net.Client/README.md).

- **Zero External Broker/DB Dependencies:** References only `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client`.
- **Single Shared Endpoint by Default:** `AddSagaStateMachine<TStateMachine, TState>()` + `ConfigureEndpoints()` binds all event adapters for a saga onto one convention endpoint (for example, `OrderStateMachine` → `"order"`), respecting `SagaDefinition<TState>` precedence (`Global < SagaDefinition < Explicit ReceiveEndpoint`).
- **Assembly-Scan Safe:** Internal event consumer adapters are open generic definitions (`SagaEventConsumer<TStateMachine, TState, TMessage>`), so `AddConsumers(Assembly)` never discovers or collides with them.
- **Fail-Fast Validation:** Omitting `.InMemoryRepository()` or `.EntityFrameworkRepository<TState, TDbContext>()` throws `ServiceBrokerConfigurationException` during post-registration validation.
- **Compile-Time Safety & No `Reflection.Emit`:** State machine graphs compile once at startup; correlated lookups use closure-captured `ParameterBox<TProperty>` expressions for parameterized SQL queries and cached compiled delegates in memory.

## Installation

> **Upcoming NuGet package:** `ServiceBroker.Net.Sagas` is configured for packaging (`sagas/v*` releases) and has not yet been published to NuGet.org. Until published, add a project reference directly in your repository:

```xml
<ProjectReference Include="..\path\to\src\ServiceBroker.Net.Sagas\ServiceBroker.Net.Sagas.csproj" />

<!-- Optional: durable EF Core persistence, row locking & Outbox/Inbox atomicity -->
<ProjectReference Include="..\path\to\src\ServiceBroker.Net.EntityFrameworkCore\ServiceBroker.Net.EntityFrameworkCore.csproj" />

<!-- Optional: zero-Docker in-memory saga testing -->
<ProjectReference Include="..\path\to\src\ServiceBroker.Net.Testing\ServiceBroker.Net.Testing.csproj" />
```

Once published:

```bash
dotnet add package ServiceBroker.Net.Sagas
dotnet add package ServiceBroker.Net.EntityFrameworkCore # optional
dotnet add package ServiceBroker.Net.Testing             # optional
```

## Quickstart

```csharp
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas;

[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total);

[MessageType("urn:message:orders:payment-received:v1")]
public sealed record PaymentReceived(Guid OrderId);

[MessageType("urn:message:orders:payment-expired:v1")]
public sealed record PaymentExpired(Guid OrderId);

[MessageType("urn:message:orders:order-completed:v1")]
public sealed record OrderCompleted(Guid OrderId, decimal Total);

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
                .Publish(ctx => new OrderCompleted(ctx.Saga.CorrelationId, ctx.Saga.TotalAmount))
                .TransitionTo(Paid)
                .Finalize(),
            When(PaymentTimeout.Received)
                .Finalize());

        SetCompletedWhenFinalized();
    }
}
```

Register the state machine with either `InMemoryRepository()` (development/tests) or `EntityFrameworkRepository<TState, TDbContext>()` (production):

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://localhost:5001"));

    // Convention endpoint ("order") shared by all events of OrderStateMachine:
    cfg.AddSagaStateMachine<OrderStateMachine, OrderState>()
        .InMemoryRepository(); // or .EntityFrameworkRepository<OrderState, AppDbContext>()

    cfg.ConfigureEndpoints();
});
```

### Custom Endpoint & Middleware via `SagaDefinition<TState>`

Override `EndpointName`, `ConcurrentMessageLimit`, `PublishFaults`, and `ConfigureSaga(IReceiveEndpointConfigurator)` to co-locate endpoint settings with your saga:

```csharp
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Sagas;

public sealed class OrderSagaDefinition : SagaDefinition<OrderState>
{
    public OrderSagaDefinition()
    {
        EndpointName = "orders-saga";
        ConcurrentMessageLimit = 8;
        PublishFaults = true;
    }

    protected override void ConfigureSaga(IReceiveEndpointConfigurator endpointConfigurator)
    {
        endpointConfigurator.UseImmediateRetry(r => r.Interval(3, TimeSpan.FromMilliseconds(100)));
        endpointConfigurator.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(1)));
    }
}

// Registration:
cfg.AddSagaStateMachine<OrderStateMachine, OrderState, OrderSagaDefinition>()
    .InMemoryRepository();
cfg.ConfigureEndpoints();
```

To bind explicitly on a named receive endpoint instead of using a convention endpoint, call `ConfigureSaga<TStateMachine, TState>()` (no duplicate convention endpoint is created when combined with `ConfigureEndpoints()`):

```csharp
cfg.ReceiveEndpoint("custom-orders-saga", ep =>
{
    ep.ConfigureSaga<OrderStateMachine, OrderState>();
});
```

## State Machine DSL Reference

### Lifecycle Blocks & Hooks

| Method | Purpose |
| :--- | :--- |
| `InstanceState(x => x.CurrentState)` | Binds the required `string` state property on `TState`. |
| `State(() => MyState)` | Explicitly initializes/registers a `SagaState` property (declared properties are also auto-initialized). |
| `Initially(binders...)` | Handles events while the saga is in the built-in `Initial` state. |
| `During(state, binders...)` | Handles events while in `state` (also accepts two states or a `SagaState[]`). |
| `DuringAny(binders...)` | Handles or ignores events across all non-initial states. |
| `When(sagaEvent)` / `Ignore(sagaEvent)` | Starts an activity pipeline or ignores/acknowledges an event. |
| `WhenEnter(state, ...)` / `WhenLeave(state, ...)` | Runs strictly when transitioning into or out of `state`. |
| `WhenEnterAny(...)` / `WhenLeaveAny(...)` | Runs on every state transition entry or exit. |
| `Finally(...)` | Runs whenever the saga transitions into the built-in `Final` state. |
| `SetCompletedWhenFinalized()` | Deletes the persisted saga row/entry when reaching `Final` (including `Initial` → `Final`). |
| `SetCompleted(predicate)` | Deletes the persisted saga instance when `predicate(state)` returns `true`. |

Chained transitions within a single event dispatch are loop-guarded at **`DefaultMaxTransitionDepth = 32`**. Each persisted mutation increments `ISagaState.Version`.

### Activity Pipeline & Control Flow

All fluent activity builders implement `IEventActivityBinder<TState>` (exposing `SagaEvent` and `IsIgnored`) and execute in declared order with full `CancellationToken` propagation:

- **Callbacks:** `Then`, `ThenAsync`.
- **Messaging:** `Publish`, `PublishAsync`, `Send` (static or dynamic endpoint selector), `SendAsync`, `Respond`, `RespondAsync` (replies directly to `IRequestClient<TRequest>` callers).
- **Scheduling:** `Schedule` (static or per-instance delay override), `ScheduleAsync`, `Unschedule`.
- **Transitions:** `TransitionTo(state)`, `Finalize()`.
- **Branching:** `If`, `IfElse`, `IfAsync`, `IfElseAsync`, and `Switch(selector, cfg => ...)` on typed binders using `ISwitchActivityConfigurator<TState, TMessage, TKey>.WhenCase(key, ...)` and `DefaultCase(...)`.
- **Exception Handling:** `Catch<TException>(ex => ... .Rethrow())` wraps preceding activities in the binder with typed `BehaviorExceptionContext<TState, TMessage, TException>` handling. `OutOfMemoryException`, active `OperationCanceledException`, and `SagaConcurrencyException` are **never** swallowed.
- **DI Activities:** `Activity<TActivity>()` resolves scoped `ISagaActivity<TState>` or `ISagaActivity<TState, TMessage>` from the delivery's `IServiceProvider`.

```csharp
During(AwaitingPayment,
    When(OrderSubmitted)
        .Switch(
            ctx => ctx.Message.Total >= 1_000m ? "high" : "standard",
            sw => sw
                .WhenCase("high", b => b.TransitionTo(AwaitingApproval))
                .DefaultCase(b => b.TransitionTo(AwaitingPayment)))
        .Activity<RecordOrderMetricsActivity>()
        .Catch<InvalidOperationException>(ex => ex
            .Then(ctx => ctx.Saga.LastError = ctx.Exception.Message)
            .Publish(ctx => new OrderFailed(ctx.Saga.CorrelationId, ctx.Exception.Message))
            .Finalize()));
```

### Fork-Join `CompositeEvent`

Combine **2 to 31** unique constituent events into a single join event backed by an `int` bitmask property on `TState`. Duplicate constituent deliveries never double-fire the composite event.

```csharp
public SagaEvent FulfillmentReady { get; private set; } = null!;
public SagaEvent<InventoryReserved> InventoryReserved { get; private set; } = null!;
public SagaEvent<PaymentCaptured> PaymentCaptured { get; private set; } = null!;

// Inside state machine constructor:
CompositeEvent(() => FulfillmentReady, x => x.ReadinessBits, InventoryReserved, PaymentCaptured);
// Pass CompositeEventOptions.IncludeInitial to allow constituent events during Initial:
// CompositeEvent(() => FulfillmentReady, x => x.ReadinessBits, CompositeEventOptions.IncludeInitial, InventoryReserved, PaymentCaptured);

During(Processing,
    When(FulfillmentReady)
        .TransitionTo(ReadyToShip));
```

## Correlation & Instance Creation

Configure how incoming messages locate or initialize saga instances inside `Event(() => MyEvent, x => ...)`:

| Method | Behavior |
| :--- | :--- |
| `CorrelateById(c => c.Message.OrderId)` | Matches `ISagaState.CorrelationId`. Returning `Guid.Empty` throws `SagaCorrelationException`. |
| `CorrelateByContextId()` | Matches the incoming message envelope's `ConsumeContext.CorrelationId`. |
| `CorrelateBy(s => s.ExternalRef, c => c.Message.ExternalRef)` | Translates to parameterized SQL (`WHERE [s].[ExternalRef] = @__Value_0`) via `ParameterBox<TProperty>` on durable stores and evaluates a cached compiled getter in memory. A `null` lookup value is treated as missing (never matching `IS NULL`). |
| `SelectId(c => Guid.CreateVersion7())` | Supplies the `CorrelationId` for newly created saga instances (commonly paired with `CorrelateBy`). |
| `SetSagaFactory(c => new OrderState(...))` | Supplies a custom factory when initiating a saga (required when `TState` lacks a public parameterless constructor). |
| `InsertOnInitial = false` | Prevents the event from inserting a new instance even when handled in `Initially`. |

## Missing-Instance & Unhandled-Event Policies

- **Missing Instance (`OnMissingInstance`):** When no saga matches and the event cannot initiate a new instance:
  - `m.Fault()` *(default for regular events)* — throws `SagaNotFoundException`.
  - `m.Discard()` *(default for schedule receipt events)* — acknowledges cleanly without error.
  - `m.Execute(ctx => ...)` / `m.ExecuteAsync(async ctx => ...)` — runs custom logic (for example, returning a not-found reply via `RespondAsync`) and acknowledges.
- **Unhandled Event (`OnUnhandledEvent`):** When an existing saga receives an event with no handler or `Ignore(...)` rule in its current state:
  - `UnhandledEventBehavior.Throw` *(default)* — throws `SagaUnhandledEventException`.
  - `UnhandledEventBehavior.Ignore` — logs warning `EventId 9007`, increments `servicebroker.sagas.unhandled_events`, and acknowledges cleanly.

## Scheduling & Stale-Timeout Protection

`Schedule(...)` integrates directly with ServiceBroker.NET's native SQL Server `BEGIN CONVERSATION TIMER` scheduler (`IMessageScheduler`):

- **Default Routing:** Sends point-to-point to the saga's own endpoint (`DestinationEndpoint` overrides it; `UsePublish = true` publishes multicast instead).
- **Partition Key:** Sets `PartitionKey = CorrelationId.ToString("D")` by default (`UsePartitionKey = true`) to preserve per-saga FIFO ordering.
- **Reschedule Auto-Cancel:** Scheduling an already-pending `SagaSchedule<TState, TMessage>` cancels the previous token best-effort before creating the new one.
- **Stale-Token Guard:** Each schedule pre-allocates a UUIDv7 `SendContext.ScheduleTokenId`, persists it on the saga's `Guid?` token property, and stamps header **`x-sb-saga-schedule-token`** (`SagaHeaders.ScheduleTokenId`). When the receipt arrives with a token header that no longer matches the saga's token property (due to `Unschedule` or a reschedule race), it is discarded safely (`EventId 9006`, `servicebroker.sagas.stale_schedules_ignored`) without mutating state. On a match, the token property is cleared before running `When(schedule.Received)`.
- **Manually Published Receipts:** Messages delivered to `schedule.Received` without the token header still execute normally.
- **Default Missing-Instance Policy:** Schedule receipt events default to `Discard` so late timeouts arriving after finalization are harmless.

```csharp
Schedule(() => PaymentTimeout, x => x.PaymentTimeoutTokenId, s =>
{
    s.Delay = TimeSpan.FromMinutes(15);
    // Optional dynamic delay:
    // s.DelayProvider = ctx => ctx.Saga.IsVip ? TimeSpan.FromHours(1) : TimeSpan.FromMinutes(15);
    // Optional routing overrides:
    // s.UsePublish = true;
    // s.DestinationEndpoint = "billing-timers";
    // s.UsePartitionKey = false;
});
```

## Concurrency, EF Core Outbox/Inbox Atomicity & Ordering

### In-Memory Repository (`InMemorySagaRepository<TState>`)

- Per-`CorrelationId` reference-counted `SemaphoreSlim` serializes competing events for the same saga while allowing distinct `CorrelationId`s to run concurrently.
- `InMemorySagaRepositoryOptions.CloneOnRead` (default `true`) clones state via JSON before executing activities and rolls back uncommitted in-memory mutations if an activity throws.

### EF Core Repository (`EntityFrameworkSagaRepository<TState, TDbContext>`)

See [`ServiceBroker.Net.EntityFrameworkCore`](../ServiceBroker.Net.EntityFrameworkCore/README.md) for full mapping and configuration details.

| Mode (`SagaConcurrencyMode`) | Behavior |
| :--- | :--- |
| `Optimistic` *(default)* | Uses `ISagaState.Version` as a concurrency token and retries conflicts / initial-insert PK races up to `MaxConcurrencyRetries` (default `5`) with jittered backoff (`25ms` base, `500ms` max) via `TimeProvider`. |
| `Pessimistic` | Uses `ISagaLockStrategy` (`AutoDetect` default): SQL Server `WITH (UPDLOCK, ROWLOCK)`, PostgreSQL `FOR UPDATE`, or EF Core LINQ + optimistic `Version` fallback (`UseGenericLocking()`). |

- **Atomic Saga + Outbox + Inbox:** When combined with `AddEntityFrameworkOutbox<TDbContext>()` and `UseEntityFrameworkInbox<TDbContext>()`, `EntityFrameworkSagaRepository` detects `dbContext.Database.CurrentTransaction != null` and joins `InboxConsumeFilter`'s transaction—committing `InboxState`, `TState`, domain entities, and `OutboxMessage` rows (including scheduled timeouts) in **one** SQL transaction.
- **Zero Duplicate Outgoing on Retry:** When the repository owns the transaction, it calls `IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()` before retrying. When `InboxConsumeFilter` owns the transaction, `SagaConcurrencyException` triggers full DB rollback, `ChangeTracker.Clear()`, and outgoing buffer clearing inside `CreateExecutionStrategy().ExecuteAsync(...)` so `EnableRetryOnFailure()` works safely with zero duplicate sends.

### Ordering Recommendation: `PartitionKey = CorrelationId`

For strict per-saga FIFO message ordering across multiple worker replicas, set **`ctx.PartitionKey = orderId.ToString("D")`** when sending or publishing commands/events targeting a saga (and keep `UsePartitionKey = true` on schedules). SQL Server Service Broker conversation groups serialize delivery per partition key while scaling distinct sagas in parallel, dramatically reducing concurrency conflicts.

## Observability & Diagnostics

### OpenTelemetry Spans (`ServiceBrokerDiagnostics.ActivitySource`)

- `ActivityKind.Internal` child spans named **`"saga {StateMachineName} {EventName}"`**.
- Bounded tags: `servicebroker.saga.machine`, `servicebroker.saga.event`, `servicebroker.saga.state.from`, `servicebroker.saga.state.to`, `servicebroker.saga.outcome` (plus `servicebroker.correlation_id` on spans only — never on metrics).

### Metrics (`ServiceBrokerMetrics.Meter`, `ServiceBrokerSagaMetrics`)

| Instrument | Type / Unit | Notes |
| :--- | :--- | :--- |
| `servicebroker.sagas.started` | `Counter<long>` (`{saga}`) | Created saga instances |
| `servicebroker.sagas.transitions` | `Counter<long>` (`{transition}`) | Completed state transitions |
| `servicebroker.sagas.finalized` | `Counter<long>` (`{saga}`) | Instances reaching `Final` |
| `servicebroker.sagas.concurrency_conflicts` | `Counter<long>` (`{conflict}`) | Optimistic/PK concurrency conflicts |
| `servicebroker.sagas.stale_schedules_ignored` | `Counter<long>` (`{message}`) | Discarded stale timeout deliveries |
| `servicebroker.sagas.unhandled_events` | `Counter<long>` (`{event}`) | Events arriving with no handler |
| `servicebroker.sagas.duration` | `Histogram<double>` (`ms`) | Saga event dispatch duration |

### Structured Log Event IDs (`SagaLogEventIds`, `9001`–`9010`)

| EventId | Constant | Level | Meaning |
| :---: | :--- | :--- | :--- |
| `9001` | `SagaCreated` | `Debug` | New saga instance created |
| `9002` | `SagaTransitioned` | `Debug` | State transition completed |
| `9003` | `SagaFinalized` | `Debug` | Saga reached `Final` (with deletion flag) |
| `9004` | `SagaConcurrencyConflict` | `Warning` | Concurrency conflict detected |
| `9005` | `SagaInstanceNotFound` | `Debug` | No matching saga instance found |
| `9006` | `SagaStaleScheduleIgnored` | `Debug` | Stale scheduled token discarded |
| `9007` | `SagaUnhandledEvent` | `Warning` | Unhandled event in current state |
| `9008` | `SagaScheduleCreated` | `Debug` | Scheduled message created |
| `9009` | `SagaScheduleCancelled` | `Debug` | Scheduled message cancelled |
| `9010` | `SagaActivityFailed` | `Error` | Activity pipeline threw an unhandled exception |

## Testing with `ITestHarness`

Use `harness.GetSagaStateMachineHarness<TStateMachine, TState>()` from [`ServiceBroker.Net.Testing`](../ServiceBroker.Net.Testing/README.md) for event-driven (zero-polling-sleep) saga verification with both `InMemorySagaRepository<TState>` and SQLite `EntityFrameworkSagaRepository<TState, TDbContext>`:

```csharp
ISagaStateMachineTestHarness<OrderStateMachine, OrderState> sagaHarness =
    harness.GetSagaStateMachineHarness<OrderStateMachine, OrderState>();

Guid orderId = Guid.CreateVersion7();
await harness.Bus.PublishAsync(new OrderSubmitted(orderId, 49.95m));

Assert.IsNotNull(await sagaHarness.ExistsAsync(orderId, sagaHarness.StateMachine.AwaitingPayment));
Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment));
Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<OrderSubmitted>(m => m.OrderId == orderId));

// Advance virtual time to fire PaymentTimeout:
manualTime.Advance(TimeSpan.FromMinutes(15));
Assert.IsTrue(await sagaHarness.NotExistsAsync(orderId)); // SetCompletedWhenFinalized() deleted row
```

## Documentation & Resources

- **EF Core Package:** [`ServiceBroker.Net.EntityFrameworkCore`](../ServiceBroker.Net.EntityFrameworkCore/README.md)
- **Testing Harness Package:** [`ServiceBroker.Net.Testing`](../ServiceBroker.Net.Testing/README.md)
- **Client SDK Package:** [`ServiceBroker.Net.Client`](../ServiceBroker.Net.Client/README.md)
- **Abstractions Package:** [`ServiceBroker.Net.Abstractions`](../ServiceBroker.Net.Abstractions/README.md)
- **Repository Root & Quickstart:** [`ServiceBroker.NET`](../../README.md)
- **Feature Specification:** [`docs/fullfeature/07-sagas-and-state-machines.md`](../../docs/fullfeature/07-sagas-and-state-machines.md)
- **License:** [MIT](../../LICENSE)
