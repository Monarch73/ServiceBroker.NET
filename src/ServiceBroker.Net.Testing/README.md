# ServiceBroker.Net.Testing

Zero-Docker **in-memory test harness (`ITestHarness`)** for [**ServiceBroker.NET**](https://github.com/Monarch73/ServiceBroker.NET).

`ServiceBroker.Net.Testing` plugs an in-memory broker directly into `ServiceBroker.Net.Client`'s internal transport seam so your unit tests execute the **real** client pipeline—serialization, URN routing, polymorphic dispatch, DI scopes, middleware filters, upcasters, `ConsumeContext` buffering, immediate retries, delayed redelivery, and Request/Response—in milliseconds with **zero SQL Server**, **zero Docker**, and **zero open sockets**.

## Key Features

- **Real Client Pipeline, Zero Mocks:** Runs `OutgoingMessagePipeline`, `MessageDispatcher`, `DeliveryExecutionCoordinator`, and `ConsumeStreamWorker` end-to-end against an in-memory broker.
- **Awaitable Probe Lists:** `Sent`, `Published`, `Scheduled`, `Consumed`, `Faulted`, `DeadLettered`, `GetPendingScheduledMessageCount()`, `RecurringScheduler`, `GetActiveRecurringScheduleCount()`, `HasRegisteredEndpoint(string)`, scoped `GetConsumerHarness<TConsumer>()`, and event-driven `GetSagaStateMachineHarness<TStateMachine, TState>()` with `AnyAsync`, `FirstOrDefaultAsync`, and `SelectAsync`.
- **Broker-Durable Batch Consumers (`IConsumer<Batch<T>>`):** Test `ConfigureBatchConsumer<TConsumer, TMessage>(...)`, `ManualTimeProvider` `TimeLimit` flushes, `PartitionKey` FIFO pipelining, `MaxClientCreditsPerStream` credit validation, `harness.Consumed.SelectAsync<Batch<T>>()` and `SelectAsync<T>()`, and per-item `Fault<T>` / DLQ assertions with zero Docker.
- **Temporary / Per-Instance Fan-Out Endpoints:** Test `TemporaryEndpoint(...)` fan-out delivery, graceful teardown on `StopAsync()`, virtual-time orphan reaping with `TimeProvider`, and `EnableDeadLetterQueue = false` with `PublishFaults = true`.
- **Topic, Header & Alternate Routing Parity:** Test `BindRoutingKey<T>`, `BindHeaders<T>`, `Bind<T>`, deduplicated fan-out, `TestHarnessOptions.AlternateEndpoint`, and `AlternateEndpointsByMessageType` using the shared `SubscriptionRouteMatcher` with zero Docker.
- **Virtual Time (`TimeProvider`):** Plug in a manual/`FakeTimeProvider` for instant, deterministic testing of delayed redeliveries, request timeouts, delivery lease expiry, and message TTL expiration.
- **Fault & Edge-Case Simulation:** Inject raw/corrupt envelope bytes (`InjectRawEnvelopeAsync`) and simulate broker delivery rollbacks / poison-message quarantine (`SimulateDeliveryAbandonAsync`).
- **Override Existing Registrations:** Call `AddServiceBrokerTestHarness()` after an app's `AddServiceBrokerClient(...)` setup (e.g., in `WebApplicationFactory`) to swap in the in-memory transport cleanly.

## Installation

```bash
dotnet add package ServiceBroker.Net.Testing
```

> `ServiceBroker.Net.Client` and `ServiceBroker.Net.Abstractions` are pulled in automatically as transitive dependencies.

## Quickstart

### 1. Standalone Consumer & Publisher Test

```csharp
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

var services = new ServiceCollection();
services.AddServiceBrokerTestHarness(cfg =>
{
    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConfigureConsumer<OrderCommandConsumer>();
    });
});

await using ServiceProvider provider = services.BuildServiceProvider();
ITestHarness harness = provider.GetRequiredService<ITestHarness>();
await harness.StartAsync();

ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("orders");
await endpoint.SendAsync(new SubmitOrder("ord-1", "cust-1", 49.95m));

// Awaitable probe assertions
Assert.IsTrue(await harness.Sent.AnyAsync<SubmitOrder>(m => m.OrderId == "ord-1"));
Assert.IsTrue(await harness.Consumed.AnyAsync<SubmitOrder>(m => m.OrderId == "ord-1"));

IConsumerTestHarness<OrderCommandConsumer> consumerHarness =
    harness.GetConsumerHarness<OrderCommandConsumer>();
Assert.IsTrue(await consumerHarness.Consumed.AnyAsync<SubmitOrder>());

// Atomic Consume-and-Forward event published inside the consumer
Assert.IsTrue(await harness.Published.AnyAsync<OrderSubmitted>(e => e.OrderId == "ord-1"));
```

### 2. Overriding an Existing `AddServiceBrokerClient(...)` Registration

When testing an application host or DI module that already calls `AddServiceBrokerClient(...)`, call `AddServiceBrokerTestHarness()` without a client configuration callback to replace the gRPC transport in place:

```csharp
services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://broker.internal:5001"));
    cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<OrderCommandConsumer>());
});

services.AddServiceBrokerTestHarness();
```

## `ITestHarness` Probe Lists

| Probe | Record Type | What It Captures |
| :--- | :--- | :--- |
| `Sent` | `SentMessageRecord` | Point-to-point `SendAsync`, `SendBatchAsync`, and `RequestAsync` submissions (`IsBatch`, `IsRequest`, `FromConsumerAck`). |
| `Published` | `PublishedMessageRecord` | Multicast `PublishAsync` / `PublishBatchAsync` events with exact matched `SubscriberCount` and `FromConsumerAck`. |
| `Scheduled` | `ScheduledMessageRecord` | Scheduled sends and publishes with `TokenId`, `EndpointName`, `ScheduledEnqueueTimeUtc`, and `FromConsumerAck`. |
| `Consumed` | `ConsumedMessageRecord` | Successfully consumed deliveries with deserialized payload, bound `ConsumerTypes`, `RetryAttempt`, and `RedeliveryAttempt`. |
| `Faulted` | `FaultedMessageRecord` | Failed consumer/pipeline attempts with the original `Exception` instance, `RetryAttempt`, and `RedeliveryAttempt`. |
| `DeadLettered` | `DeadLetteredMessageRecord` | Terminal DLQ deliveries with `DeadLetterReason`, `DeadLetterEnvelope`, `FaultMetadata`, and `RawBodyBase64` for corrupt payloads. |
| `GetConsumerHarness<TConsumer>()` | `IConsumerTestHarness<TConsumer>` | Live filtered `Consumed` and `Faulted` probes scoped to a single consumer CLR type. |
| `GetSagaStateMachineHarness<TStateMachine, TState>()` | `ISagaStateMachineTestHarness<TStateMachine, TState>` | Event-driven (zero-polling-sleep) `Created`, `Sagas`, `Consumed`, `Faulted`, `ExistsAsync`, `NotExistsAsync`, `Contains`, `ContainsInState`, and `ContainsInStateAsync` probes. |

## Virtual Time (`TimeProvider`) Tip

Configure `TestHarnessOptions.TimeProvider` (or register a `TimeProvider` singleton in DI) to control broker timers deterministically:

```csharp
var manualTime = new ManualTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));

services.AddServiceBrokerTestHarness(
    cfg =>
    {
        cfg.ReceiveEndpoint("orders", ep =>
        {
            ep.ConfigureConsumer<FlakyConsumer>();
            ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(1)));
        });
    },
    harness => harness.TimeProvider = manualTime);
```

- **Broker timers** (delayed redeliveries, request timeouts, delivery lease expiry, message TTL checks, and record timestamps) use the harness's configured `TimeProvider`.
- **Probe wait timeouts** (`TestHarnessOptions.TestTimeout` and `TestInactivityTimeout`) intentionally use wall-clock `TimeProvider.System` with event-driven signaling so tests using a frozen virtual clock never deadlock.

## Virtual-Time Message Scheduling & Cancellation

`ITestHarness` backs `IMessageScheduler`, `harness.Bus.Schedule*`, `ConsumeContext.Schedule*`, and future `SendContext.ScheduledEnqueueTime` with a `TimeProvider.CreateTimer` in-memory scheduler (`harness.Scheduled` and `harness.GetPendingScheduledMessageCount()`):

```csharp
var manualTime = new ManualTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));

services.AddServiceBrokerTestHarness(
    cfg => cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<OrderCommandConsumer>()),
    harness => harness.TimeProvider = manualTime);

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

// Schedule a send and a publish
ScheduledMessageHandle sendHandle = await harness.Bus.ScheduleSendAsync(
    "orders",
    TimeSpan.FromMinutes(10),
    new SubmitOrder("ord-sched", "cust-1", 49.95m));

ScheduledMessageHandle cancelHandle = await harness.Bus.SchedulePublishAsync(
    TimeSpan.FromMinutes(5),
    new OrderSubmitted("ord-cancel", 10.00m, manualTime.GetUtcNow()));

Assert.IsTrue(await harness.Scheduled.AnyAsync<SubmitOrder>(m => m.OrderId == "ord-sched"));
Assert.AreEqual(2, harness.GetPendingScheduledMessageCount());

// Cancel before timer expiration
Assert.IsTrue(await harness.Bus.CancelScheduledAsync(cancelHandle.TokenId));
Assert.AreEqual(1, harness.GetPendingScheduledMessageCount());

// Advance virtual clock — only the uncancelled message delivers
manualTime.Advance(TimeSpan.FromMinutes(10));
Assert.IsTrue(await harness.Consumed.AnyAsync<SubmitOrder>(m => m.OrderId == "ord-sched"));
Assert.AreEqual(0, harness.GetPendingScheduledMessageCount());

// Transparent scheduling via SendContext.ScheduledEnqueueTime
ISendEndpoint orders = await harness.Bus.GetSendEndpointAsync("orders");
await orders.SendAsync(
    new SubmitOrder("ord-ctx", "cust-2", 19.95m),
    ctx => ctx.ScheduledEnqueueTime = manualTime.GetUtcNow().AddMinutes(2));
Assert.AreEqual(1, harness.GetPendingScheduledMessageCount());
manualTime.Advance(TimeSpan.FromMinutes(2));
Assert.IsTrue(await harness.Consumed.AnyAsync<SubmitOrder>(m => m.OrderId == "ord-ctx"));
```

## Virtual-Time Recurring CRON Scheduling

`ITestHarness` backs `IRecurringMessageScheduler` (`harness.RecurringScheduler` and `harness.GetActiveRecurringScheduleCount()`) with `InMemoryRecurringScheduler` driven deterministically by `TimeProvider.CreateTimer`, matching SQL Server DST, pause preservation, trigger-now, and misfire semantics with zero Docker:

- **`harness.RecurringScheduler`:** Supports `UpsertRecurringSendAsync`, `UpsertRecurringPublishAsync`, `PauseRecurringAsync`, `ResumeRecurringAsync`, `TriggerRecurringNowAsync`, and `DeleteRecurringAsync`. Startup declarations registered via `cfg.AddRecurringSend<T>` / `cfg.AddRecurringPublish<T>` execute automatically during `harness.StartAsync()`.
- **`harness.GetActiveRecurringScheduleCount()`:** Returns the number of currently active (unpaused) recurring schedules.
- **`TestHarnessOptions.RecurringMisfireGracePeriod` (default `00:01:00`):** Controls when advancing virtual time past a due timestamp triggers `RecurringMisfirePolicy.SkipMissed` vs. `RecurringMisfirePolicy.FireOnceIfMissed`.

```csharp
var fakeTime = new FakeTimeProvider(DateTimeOffset.Parse("2026-03-08T06:55:00Z")); // US spring-forward DST morning

services.AddServiceBrokerTestHarness(
    cfg =>
    {
        cfg.ReceiveEndpoint("reports", ep => ep.ConfigureConsumer<ReportConsumer>());
    },
    harness =>
    {
        harness.TimeProvider = fakeTime;
        harness.RecurringMisfireGracePeriod = TimeSpan.FromSeconds(60);
    });

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

await harness.RecurringScheduler.UpsertRecurringSendAsync(
    "reports:daily",
    "reports",
    "30 2 * * *",
    new RunDailyReport(),
    opt =>
    {
        opt.TimeZoneId = "America/New_York";
        opt.MisfirePolicy = RecurringMisfirePolicy.FireOnceIfMissed;
    });

Assert.AreEqual(1, harness.GetActiveRecurringScheduleCount());
fakeTime.Advance(TimeSpan.FromMinutes(10)); // Spring-forward invalid 02:30 shifts to 07:00:00Z
Assert.IsTrue(await harness.Consumed.AnyAsync<RunDailyReport>());

// Pause prevents further firings; TriggerNow still dispatches without altering pause state
Assert.IsTrue(await harness.RecurringScheduler.PauseRecurringAsync("reports:daily"));
Assert.AreEqual(0, harness.GetActiveRecurringScheduleCount());
Guid? triggeredId = await harness.RecurringScheduler.TriggerRecurringNowAsync("reports:daily");
Assert.IsNotNull(triggeredId);
```

## Virtual-Time Resilience Testing (Kill Switch, Circuit Breaker, Rate Limit & `ConsumerDefinition<T>`)

Because `EndpointResilienceRegistry` resolves the harness's `TimeProvider`, `UseKillSwitch`, `UseCircuitBreaker`, `UseRateLimit`, and `ConsumerDefinition<T>` all run deterministically under `TestHarnessOptions.TimeProvider` with zero `Thread.Sleep`:

```csharp
var manualTime = new ManualTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));

services.AddServiceBrokerTestHarness(
    cfg =>
    {
        cfg.AddConsumer<OrderCommandConsumer, OrderCommandConsumerDefinition>();
        cfg.UseKillSwitch(ks => ks
            .SetActivationThreshold(2)
            .SetTripThreshold(0.5)
            .SetRestartTimeout(TimeSpan.FromSeconds(15)));
        cfg.UseCircuitBreaker(cb =>
        {
            cb.ActiveThreshold = 2;
            cb.TripThreshold = 0.5;
            cb.ResetInterval = TimeSpan.FromSeconds(30);
        });
        cfg.UseRateLimit(rateLimit: 2, interval: TimeSpan.FromSeconds(1));
        cfg.ConfigureEndpoints();
    },
    harness => harness.TimeProvider = manualTime);

// Advance virtual time to release rate-limit permits, transition Open -> HalfOpen,
// and trigger Kill Switch single-probe recovery deterministically:
manualTime.Advance(TimeSpan.FromSeconds(1));  // Replenishes rate-limit window
manualTime.Advance(TimeSpan.FromSeconds(15)); // Triggers Kill Switch HalfOpen probe
manualTime.Advance(TimeSpan.FromSeconds(30)); // Allows Circuit Breaker HalfOpen probe
```

- **Circuit Breaker:** Fast-failed deliveries throw `CircuitBreakerOpenException` inside `IConsumeFilter`s, so `harness.Faulted` captures them directly.
- **Kill Switch:** When tripped, the in-memory `ConsumeStream` receives zero `GrantCredits` frames and stops dispatching until `manualTime.Advance(...)` fires `RestartTimeout` for the single probe credit.

## Testing Batch Consumers (`IConsumer<Batch<T>>`)

`ITestHarness` supports full in-memory parity for `IConsumer<Batch<TMessage>>` without SQL Server or Docker:

- **`TestHarnessOptions.MaxClientCreditsPerStream` (default `256`):** Mirrors the broker service's credit cap. Opening a pipelined batch stream whose `EffectiveInitialCredits` exceeds `MaxClientCreditsPerStream` throws `ServiceBrokerConfigurationException`.
- **`ManualTimeProvider` / `TimeProvider` `TimeLimit` Flush:** Partial batches flush deterministically when virtual time advances by `BatchOptions.TimeLimit` (zero wall-clock sleeps).
- **Dual Probe Assertions (`Batch<T>` and `T`):** `HarnessConsumeObserverFilter` records both the batch wrapper (`harness.Consumed.SelectAsync<Batch<T>>()`) and every individual item (`harness.Consumed.SelectAsync<T>()`), as well as corresponding `harness.Faulted` entries and `IConsumerTestHarness<TConsumer>` records.
- **`EmptyPayload` Wrapper Note:** Because `Batch<T>` implements `IReadOnlyList<ConsumeContext<T>>`, `HarnessConsumeObserverFilter` detects it via `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType` and stores an empty JSON object (`{}`) as the synthetic batch wrapper record's `Envelope.Payload` instead of attempting JSON serialization of `ConsumeContext<T>`. Each individual item record serializes its real `T` payload normally.
- **`PartitionKey` FIFO Pipelining:** When `AllowPipelinedBatchDelivery` is `true`, `InMemoryEndpointQueue` skips the single-in-flight `_inFlightPartitionKeys` throttle while preserving FIFO delivery order so partitioned messages can fill a batch up to `MessageLimit` without stalling on message #0's ACK.

```csharp
var manualTime = new ManualTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));

services.AddServiceBrokerTestHarness(
    cfg =>
    {
        cfg.ReceiveEndpoint("telemetry-ingest", ep =>
        {
            ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
            {
                batch.MessageLimit = 4;
                batch.TimeLimit = TimeSpan.FromSeconds(2);
            });
        });
    },
    harness =>
    {
        harness.TimeProvider = manualTime;
        harness.MaxClientCreditsPerStream = 256;
    });

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

ISendEndpoint endpoint = await harness.Bus.GetSendEndpointAsync("telemetry-ingest");
await endpoint.SendAsync(new TelemetryEvent("k1", 10), ctx => ctx.PartitionKey = "sensor-a");
await endpoint.SendAsync(new TelemetryEvent("k2", 20), ctx => ctx.PartitionKey = "sensor-a");

// Flush partial batch deterministically by advancing virtual time
manualTime.Advance(TimeSpan.FromSeconds(2));

IReadOnlyList<ConsumedMessageRecord> batches = await harness.Consumed.SelectAsync<Batch<TelemetryEvent>>();
Assert.AreEqual(1, batches.Count);
Assert.AreEqual(2, (await harness.Consumed.SelectAsync<TelemetryEvent>()).Count);
```

## Testing Temporary / Per-Instance Fan-Out Endpoints

`InMemoryBrokerState` and `InMemoryBrokerGrpcTransport` model temporary endpoint registration, ownership, `UnregisterEndpointAsync`, virtual-time orphan reaping, and DLQ-less terminal failures with zero SQL or Docker:

- **`ITestHarness.HasRegisteredEndpoint(string endpointName)`:** Returns `true` only while the endpoint is currently registered and has not been unregistered or reaped as an expired orphan.
- **Fan-Out & Graceful Teardown:** Declare multiple temporary endpoints (or distinct prefixes) subscribed to the same event contract; each receives its own copy of published events, and calling `StopAsync()` unregisters temporary endpoints cleanly so `HasRegisteredEndpoint(...)` returns `false`.
- **Virtual-Time Orphan Reaping (`TimeProvider`):** Supply a virtual `TimeProvider` (such as `FakeTimeProvider` or a manual `TimeProvider`) via `TestHarnessOptions.TimeProvider`. When a temporary stream detaches without calling `UnregisterEndpointAsync`, advancing the virtual clock past `TtlAfterDisconnect` triggers orphan reaping via `TimeProvider.CreateTimer` and removes the endpoint and its subscriptions.
- **`EnableDeadLetterQueue = false` with `PublishFaults = true`:** When a consumer on a DLQ-less temporary endpoint fails terminally, `harness.DeadLettered` records zero entries while `Fault<T>` / `Fault` events are still published atomically when `PublishFaults = true`.

```csharp
var fakeTime = new FakeTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));

services.AddServiceBrokerTestHarness(
    cfg =>
    {
        cfg.TemporaryEndpoint("cache-sync-a", ep =>
        {
            ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2);
            ep.EnableDeadLetterQueue = false; // Default
            ep.PublishFaults = true;          // Fault<T> still publishes without DLQ
            ep.ConfigureConsumer<CacheInvalidatedConsumer>();
        });

        cfg.TemporaryEndpoint("cache-sync-b", ep =>
        {
            ep.ConfigureConsumer<CacheInvalidatedConsumer>();
        });

        cfg.ReceiveEndpoint("fault-alerts", ep =>
        {
            ep.ConfigureConsumer<FaultAlertConsumer>();
        });
    },
    harness => harness.TimeProvider = fakeTime);

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

await harness.Bus.PublishAsync(new CacheInvalidated("products"));
Assert.AreEqual(2, (await harness.Consumed.SelectAsync<CacheInvalidated>()).Count);

// Graceful shutdown unregisters temporary endpoints cleanly
await harness.StopAsync();
Assert.IsFalse(harness.HasRegisteredEndpoint(tempEndpointName));
```

## Testing `Fault<T>` Events & Lifecycle Observers

`InMemoryBrokerState.ProcessNack` processes `DeliverySettlementRequest.FaultPublishes` directly on the dead-letter branch, so `IConsumer<Fault<TMessage>>`, catch-all `IConsumer<Fault>`, polymorphic `IConsumer<Fault<TBase>>`, and all five lifecycle observers (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`) run end-to-end without Docker or SQL Server:

```csharp
var services = new ServiceCollection();
services.AddServiceBrokerTestHarness(cfg =>
{
    cfg.UseBrokerService(opt => opt.PublishFaults = true);

    cfg.AddConsumeObserver<RecordingConsumeObserver>();

    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConfigureConsumer<FailingOrderConsumer>();
    });

    cfg.ReceiveEndpoint("fault-alerts", ep =>
    {
        ep.ConfigureConsumer<SubmitOrderFaultConsumer>(); // IConsumer<Fault<SubmitOrder>>
        ep.ConfigureConsumer<CatchAllFaultConsumer>();    // IConsumer<Fault>
    });
});

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

// Or connect observers dynamically on the harness bus
var dynamicObserver = new DiagnosticConsumeObserver();
using IDisposable sub = harness.Bus.ConnectConsumeObserver(dynamicObserver);

ISendEndpoint orders = await harness.Bus.GetSendEndpointAsync("orders");
await orders.SendAsync(new SubmitOrder("ord-fail", "cust-1", 49.95m));

// Assert typed Fault<T>, catch-all Fault, and DLQ delivery
Assert.IsTrue(await harness.DeadLettered.AnyAsync<SubmitOrder>(m => m.OrderId == "ord-fail"));
Assert.IsTrue(await harness.Published.AnyAsync<Fault<SubmitOrder>>(f => f.Message.OrderId == "ord-fail"));
Assert.IsTrue(await harness.Published.AnyAsync<Fault>(f => f.FaultedMessageTypes.Contains("urn:message:orders:submit-order:v1")));
Assert.IsTrue(await harness.Consumed.AnyAsync<Fault<SubmitOrder>>());
Assert.IsTrue(await harness.Consumed.AnyAsync<Fault>());
```

## Testing Topic Wildcard Routing, Header Filters & Alternate Endpoints

`InMemoryEndpointQueue` evaluates subscription bindings using the exact same `SubscriptionRouteMatcher` as `ServiceBroker.Net.Service`, including per-endpoint deduplication, `HeaderMatchMode.All`/`Any`, combined bindings, `TestHarnessOptions.AlternateEndpoint` / `AlternateEndpointsByMessageType`, and `sb-alternate-reason` loop prevention:

```csharp
services.AddServiceBrokerTestHarness(
    cfg =>
    {
        cfg.ReceiveEndpoint("eu-orders", ep =>
        {
            ep.ConfigureConsumer<RegionalOrderConsumer>();
            ep.BindRoutingKey<OrderSubmitted>("orders.eu.*");
        });

        cfg.ReceiveEndpoint("unroutable", ep =>
        {
            ep.ConfigureConsumer<UnroutableOrderConsumer>();
            ep.BindHeaders<OrderSubmitted>(new Dictionary<string, string>
            {
                [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
            });
        });
    },
    harness => harness.AlternateEndpoint = "unroutable");

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

await harness.Bus.PublishAsync(
    new OrderSubmitted("ORD-US-1", 25m, DateTimeOffset.UtcNow),
    ctx => ctx.RoutingKey = "orders.us.standard");

Assert.IsTrue(await harness.Consumed.AnyAsync<OrderSubmitted>(m => m.OrderId == "ORD-US-1"));
Assert.AreEqual(0, (await harness.Published.SelectAsync<OrderSubmitted>()).Single().SubscriberCount);
```

See the [Developer Guide](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/developer-guide.md#topic-wildcard-routing-keys-header-routing--alternate-endpoints) for additional routing examples.

## Options (`TestHarnessOptions`)

| Property | Default | Purpose |
| :--- | :--- | :--- |
| `TestTimeout` | `5s` | Maximum wall-clock duration probe `AnyAsync` / `FirstOrDefaultAsync` / `SelectAsync` wait for a match. |
| `TestInactivityTimeout` | `500ms` | Wall-clock quiet window before `SelectAsync` returns collected matches. |
| `EnforceMaxMessageSize` | `true` | Enforces `MaxMessageSizeBytes` and `MaxBatchPayloadBytes` with `MessageTooLargeException`. |
| `SimulatePoisonGuard` | `true` | Quarantines deliveries to DLQ (`DeadLetterReason.PoisonMessageQuarantined`) when `SimulateDeliveryAbandonAsync` reaches the rollback threshold. |
| `DefaultPoisonRollbackThreshold` | `3` | Fallback rollback threshold when an endpoint does not configure `PoisonRollbackThreshold`. |
| `DeliveryLeaseDuration` | `30s` | Lease duration granted on dispatch and extended on heartbeats. |
| `MaxClientCreditsPerStream` | `256` | Maximum initial delivery credits allowed per pipelined batch consume stream (matches the default server limit). |
| `RecurringMisfireGracePeriod` | `60s` | Grace window distinguishing normal timer jitter from a misfire when evaluating recurring CRON schedules. |
| `AlternateEndpoint` | `null` | Optional durable fallback endpoint receiving publishes that match zero subscribers. |
| `AlternateEndpointsByMessageType` | *(empty)* | Per-message-type durable alternate endpoint overrides keyed by logical URN (evaluated before `AlternateEndpoint`). |
| `TimeProvider` | `null` | Optional virtual `TimeProvider` override (defaults to DI `TimeProvider` or `TimeProvider.System`). |

## Intentional Differences from Real SQL Server Service Broker

`ServiceBroker.Net.Testing` is designed for fast, deterministic inner-loop unit and component tests. Keep integration tests (`TestCategory=Integration`) against SQL Server + `ServiceBroker.Net.Service` for behaviors that depend on the database engine:

- **SQL conversation-group locks & multi-pod contention:** Partition-key FIFO is enforced in memory within a single broker instance rather than via SQL Server conversation group locking across multiple worker replicas.
- **Durability & crash recovery:** Queues, delayed timers, and DLQs live in process memory and are not persisted across restarts.
- **`sys.transmission_queue` & dialog errors:** SQL Service Broker wire-level transmission errors, `ERROR` dialog messages, and database permissions/schema deployment require real SQL Server.
- **gRPC HTTP/2 framing & TLS:** Network disconnects, mTLS handshakes, HTTP/2 flow control, and Protobuf serialization are bypassed in favor of the in-memory `IBrokerGrpcTransport`.
- **Simulated abandons & multi-consumer fault attribution:** `SimulateDeliveryAbandonAsync` assumes the abandoned consumer execution is held or canceled by the test (in memory it does not sever a TCP/HTTP2 stream), and when multiple consumers share the exact same endpoint and message type, `Faulted` records attribute the attempt to all bound consumer types on that message contract.

## Testing Sagas & State Machines (`GetSagaStateMachineHarness`)

`ITestHarness.GetSagaStateMachineHarness<TStateMachine, TState>()` returns an event-driven `ISagaStateMachineTestHarness<TStateMachine, TState>` backed by `ISagaObserver<TState>` (`TaskCompletionSource` wakeups with wall-clock `TestHarnessOptions.TestTimeout`, so frozen virtual clocks never deadlock) and `ISagaQueryRepository<TState>`. It works identically with `InMemorySagaRepository<TState>` and SQLite `EntityFrameworkSagaRepository<TState, TDbContext>`:

- **`Created` / `Sagas` (`ISagaProbeList<TState>`):** Expose `Count`, `Snapshot()`, `Contains(Guid)`, `AnyAsync(Guid, CancellationToken)`, `AnyAsync(Func<TState, bool>?, CancellationToken)`, and `SelectAsync(Func<TState, bool>?, CancellationToken)`. `Created` retains instances even after finalization/deletion; `Sagas` tracks currently active instances.
- **State & Existence Assertions:** `ExistsAsync(Guid, CancellationToken)`, `ExistsAsync(Guid, SagaState, CancellationToken)`, `NotExistsAsync(Guid, CancellationToken)`, `Contains(Guid)`, `ContainsInState(Guid, SagaState)`, and `ContainsInStateAsync(Guid, SagaState, CancellationToken)`.
- **`Consumed` / `Faulted`:** Filtered live to the saga state machine's event consumer adapters.

### Virtual-Time Scheduling & SQLite EF Core Example

```csharp
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Testing;

var manualTime = new ManualTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));
await using var connection = new SqliteConnection("Data Source=:memory:");
await connection.OpenAsync();

var services = new ServiceCollection();
services.AddDbContext<OrdersDbContext>(opt => opt.UseSqlite(connection));

services.AddServiceBrokerTestHarness(
    cfg =>
    {
        cfg.AddSagaStateMachine<OrderStateMachine, OrderState>()
            .EntityFrameworkRepository<OrderState, OrdersDbContext>(repo =>
            {
                repo.UseGenericLocking(); // Or omit for AutoDetect (uses Generic on SQLite)
            });

        cfg.ConfigureEndpoints();
    },
    harness => harness.TimeProvider = manualTime);

await using ServiceProvider sp = services.BuildServiceProvider();
await using (AsyncServiceScope init = sp.CreateAsyncScope())
{
    await init.ServiceProvider.GetRequiredService<OrdersDbContext>().Database.EnsureCreatedAsync();
}

ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

ISagaStateMachineTestHarness<OrderStateMachine, OrderState> sagaHarness =
    harness.GetSagaStateMachineHarness<OrderStateMachine, OrderState>();

Guid orderId = Guid.CreateVersion7();
await harness.Bus.PublishAsync(new OrderSubmitted(orderId, 49.95m));

Assert.IsNotNull(await sagaHarness.ExistsAsync(orderId, sagaHarness.StateMachine.AwaitingPayment));
Assert.IsTrue(await sagaHarness.ContainsInStateAsync(orderId, sagaHarness.StateMachine.AwaitingPayment));
Assert.IsTrue(await sagaHarness.Consumed.AnyAsync<OrderSubmitted>(m => m.OrderId == orderId));

// Advance virtual time to fire the saga's scheduled timeout deterministically
manualTime.Advance(TimeSpan.FromMinutes(15));
Assert.IsTrue(await sagaHarness.NotExistsAsync(orderId));
Assert.IsTrue(await sagaHarness.Created.AnyAsync(orderId));
```

## Testing EF Core Outbox & Consumer Inbox Flows

When combining `AddServiceBrokerTestHarness(...)` with [`ServiceBroker.Net.EntityFrameworkCore`](https://www.nuget.org/packages/ServiceBroker.Net.EntityFrameworkCore) (for example, backed by SQLite in-memory), `ITestHarness.StartAsync()` and `StopAsync()` automatically manage all registered `IServiceBrokerHostedService` instances—starting and stopping `OutboxDeliveryService<TDbContext>` and `InboxCleanupService<TDbContext>` alongside the in-memory client stream without starting unrelated user `IHostedService` registrations.

## Documentation & Resources

- **Sagas Package:** [`ServiceBroker.Net.Sagas`](https://www.nuget.org/packages/ServiceBroker.Net.Sagas)
- **EF Core Outbox/Inbox Package:** [`ServiceBroker.Net.EntityFrameworkCore`](https://www.nuget.org/packages/ServiceBroker.Net.EntityFrameworkCore)
- **Outbox Abstractions Package:** [`ServiceBroker.Net.Outbox.Abstractions`](https://www.nuget.org/packages/ServiceBroker.Net.Outbox.Abstractions)
- **Client SDK Package:** [`ServiceBroker.Net.Client`](https://www.nuget.org/packages/ServiceBroker.Net.Client)
- **Abstractions Package:** [`ServiceBroker.Net.Abstractions`](https://www.nuget.org/packages/ServiceBroker.Net.Abstractions)
- **Repository & Broker Service Setup:** [github.com/Monarch73/ServiceBroker.NET](https://github.com/Monarch73/ServiceBroker.NET)
- **Technical Specification & ADRs:** [docs/spec](https://github.com/Monarch73/ServiceBroker.NET/tree/main/docs/spec)
- **License:** [MIT](https://github.com/Monarch73/ServiceBroker.NET/blob/main/LICENSE)
