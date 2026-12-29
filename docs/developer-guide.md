# Developer Guide

Complete application developer guide for **ServiceBroker.NET** across all 7 NuGet packages—message contracts, publishers/senders, consumers, batching, temporary fan-out endpoints, scheduling, faults & observers, testing, transactional outbox/inbox, sagas, `.NET Aspire` hosting, TestBench MCP tooling, and building from source.

- Back to [ServiceBroker.NET README](../README.md)
- Related: [Configuration & Security Reference](./configuration-and-security-reference.md) · [DBA & Operations Runbook](./operations-runbook.md) · [Benchmarks](./benchmarks.md)

---

## Namespace Quick Reference

| Package | Namespace | Purpose |
| :--- | :--- | :--- |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Messaging` | Core messaging contracts (`IBus`, `IMessageScheduler`, `ScheduledMessageHandle`, `IRecurringMessageScheduler`, `CronExpression`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleOrigin`, `RecurringScheduleHandle`, `RecurringScheduleKeyValidator`, `IPublishEndpoint`, `ISendEndpointProvider`, `IConsumer<TMessage>`, `Batch<TMessage>`, `BatchCompletionMode`, `BatchOptions`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `Response<TResponse>`, `Fault`, `Fault<TMessage>`, `ReceiveContext`, and `I*Observer` lifecycle observer interfaces) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Protocol` | Canonical wire & DLQ models (`MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`, `ServiceBrokerHeaders`), routing contracts (`HeaderMatchMode`, `RoutingKeyValidator`, `SubscriptionBinding`, `SubscriptionBindingKey`, `SubscriptionRouteMatcher`), and URN message identity (`[MessageType]`) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Exceptions` | Domain exception types (`RequestTimeoutException`, `RequestFaultException`, `MessageSerializationException`, `CircuitBreakerOpenException`, `BrokerAuthenticationException`, `BrokerAuthorizationException`, `EndpointNotFoundException`, `TemporaryEndpointLimitExceededException`, `ServiceBrokerException`) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Diagnostics` | OpenTelemetry `ActivitySource` (`ServiceBroker.Net`), `Meter` metrics (including resilience transitions, temporary endpoint metrics with `"tmp:*"` label, rejections & rate-limit waits), & secret redaction |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Management` | Management REST API & diagnostics DTO contracts |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client` | `AddServiceBrokerClient(...)` DI registration & client runtime |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Configuration` | Client configuration, retry/redelivery, kill switch, circuit breaker, rate limiting, `ConsumerDefinition<T>`, `ITemporaryEndpointConfigurator`, and receive endpoint configurators |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Health` | Health check integration for broker gRPC connectivity |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Extensibility` | Additive extensibility seams for outbox/inbox providers (`IBrokerOutgoingSink`, `IBrokerConsumeOutgoingScope`, `IBrokerEnvelopePreparer`, `IRawBrokerTransportDispatcher`) |
| `ServiceBroker.Net.Outbox.Abstractions` | `ServiceBroker.Net.Outbox` | Provider-agnostic outbox/inbox contracts (`IOutboxStore`, `IInboxStore`, `IOutboxMessageBuffer`, `IOutboxDeliveryService`), records, `OutboxOptions`, and `ServiceBrokerOutboxMetrics` |
| `ServiceBroker.Net.Sagas` | `ServiceBroker.Net.Sagas` | `ISagaState`, `ServiceBrokerStateMachine<TState>`, `SagaDefinition<TState>`, `AddSagaStateMachine`, `ConfigureSaga`, `InMemoryRepository`, activities, correlation, scheduling, and diagnostics (`9001`–`9010`) |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore` | `AddEntityFrameworkOutbox<TDbContext>(...)`, `UseEntityFrameworkInbox<TDbContext>()`, and `EntityFrameworkRepository<TState, TDbContext>(...)` fluent registration extensions |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore.Configuration` | `AddServiceBrokerOutboxInboxEntities(...)`, `OutboxModelOptions`, `IEntityFrameworkOutboxConfigurator`, `EfCoreOutboxOptions`, `AddServiceBrokerSagaState<TState>(...)`, `SagaClassMap<TState>`, `SagaModelOptions<TState>`, and `EfCoreSagaRepositoryOptions` |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore.Entities` | `OutboxMessage` and `InboxState` EF Core persistence entities |
| `ServiceBroker.Net.EntityFrameworkCore` | `ServiceBroker.Net.EntityFrameworkCore.Locking` | `IOutboxLockStrategy`, `ISagaLockStrategy`, SQL Server, PostgreSQL, Generic, and AutoDetect lock strategies |
| `ServiceBroker.Net.Testing` | `ServiceBroker.Net.Testing` | `AddServiceBrokerTestHarness(...)`, `ITestHarness` (`RecurringScheduler`, `GetActiveRecurringScheduleCount()`), `IConsumerTestHarness<TConsumer>`, `ISagaStateMachineTestHarness<TStateMachine, TState>`, and awaitable probe lists (`Sent`, `Published`, `Scheduled`, `Consumed`, `Faulted`, `DeadLettered`, `Created`, `Sagas`) |
| `ServiceBroker.Net.Aspire.Hosting` | `Aspire.Hosting` | `ServiceBrokerResourceBuilderExtensions`: `AddServiceBroker(...)`, `WithProvisioningMode(...)`, `WithApiKeyAuth(...)`, `WithApiKeyHash(...)`, `WithManagementReadOnly(...)`, and `WithPayloadInspection(...)` |
| `ServiceBroker.Net.Aspire.Hosting` | `Aspire.Hosting.ApplicationModel` | `ServiceBrokerResource`, `ServiceBrokerProvisioningMode`, and `ServiceBrokerContainerImageTags` |

Install packages from **NuGet.org** (`ServiceBroker.Net.Abstractions` is automatically installed as a transitive dependency of `ServiceBroker.Net.Client`):

```bash
# For publisher, sender, and consumer applications:
dotnet add package ServiceBroker.Net.Client

# For shared message contract / DTO-only libraries (zero gRPC/Protobuf dependencies):
dotnet add package ServiceBroker.Net.Abstractions

# For zero-Docker in-memory consumer/publisher unit tests:
dotnet add package ServiceBroker.Net.Testing

# For Sagas & State Machines:
dotnet add package ServiceBroker.Net.Sagas

# For provider-agnostic Transactional Outbox & Consumer Inbox contracts:
dotnet add package ServiceBroker.Net.Outbox.Abstractions

# For EF Core Transactional Outbox, Consumer Inbox & Saga persistence:
dotnet add package ServiceBroker.Net.EntityFrameworkCore

# For .NET Aspire AppHost orchestration (SQL Server + Broker container + OTLP):
dotnet add package ServiceBroker.Net.Aspire.Hosting
```

---

## Step 1: Define Shared Message Contracts (`ServiceBroker.Net.Abstractions`)

Put message contracts in a shared contracts assembly referencing **only** `ServiceBroker.Net.Abstractions`. Annotate contracts with a stable URN via `[MessageType]` so services can evolve independently without CLR type coupling:

```csharp
using ServiceBroker.Net.Protocol;

namespace MyCompany.Orders.Contracts;

[MessageType("urn:message:orders:submit-order:v1")]
public sealed record SubmitOrder(string OrderId, string CustomerId, decimal TotalAmount);

[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(string OrderId, decimal TotalAmount, DateTimeOffset SubmittedAt);

[MessageType("urn:message:orders:get-order-status:v1")]
public sealed record GetOrderStatus(string OrderId);

[MessageType("urn:message:orders:order-status-reply:v1")]
public sealed record OrderStatusReply(string OrderId, string Status);
```

---

## Step 2: Publisher / Sender Application (ASP.NET Core Web API or Producer Service)

Register the client SDK in `Program.cs`—notice there is **no SQL connection string** anywhere in your app:

```csharp
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Messaging;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri(
            builder.Configuration["ServiceBroker:GrpcAddress"] ?? "http://localhost:5001");
        opt.ApplicationName = "checkout-api";
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

var app = builder.Build();
```

Inject `IBus` (singleton), `IPublishEndpoint` (scoped), `ISendEndpointProvider` (scoped), or `IRequestClient<TRequest>` (scoped) into your endpoints or services:

```csharp
// 1. Point-to-Point Command (with optional PartitionKey for strict per-order FIFO ordering)
app.MapPost("/orders", async (SubmitOrder cmd, ISendEndpointProvider endpoints, CancellationToken ct) =>
{
    ISendEndpoint ordersQueue = await endpoints.GetSendEndpointAsync("orders", ct);
    await ordersQueue.SendAsync(
        cmd,
        ctx =>
        {
            ctx.PartitionKey = cmd.OrderId;          // Guarantees strict FIFO for this OrderId
            ctx.TimeToLive = TimeSpan.FromMinutes(30);
        },
        ct);

    return Results.Accepted($"/orders/{cmd.OrderId}");
});

// 2. Atomic Multi-Message Batch (all messages commit in ONE SQL Server transaction)
app.MapPost("/orders/batch", async (IReadOnlyList<SubmitOrder> commands, ISendEndpointProvider endpoints, CancellationToken ct) =>
{
    ISendEndpoint ordersQueue = await endpoints.GetSendEndpointAsync("orders", ct);
    await ordersQueue.SendBatchAsync(commands, ctx => ctx.PartitionKey = ctx.Message.OrderId, ct);
    return Results.Accepted();
});

// 3. Pub/Sub Event Broadcast (fans out via native SQL multicast to all subscribed endpoints)
app.MapPost("/orders/{orderId}/notify", async (string orderId, IPublishEndpoint publisher, CancellationToken ct) =>
{
    await publisher.PublishAsync(new OrderSubmitted(orderId, 149.95m, DateTimeOffset.UtcNow), ct);
    return Results.Ok();
});

// 4. Synchronous-style Asynchronous Request / Response
app.MapGet("/orders/{orderId}/status", async (string orderId, IBus bus, CancellationToken ct) =>
{
    IRequestClient<GetOrderStatus> client = bus.CreateRequestClient<GetOrderStatus>("orders", TimeSpan.FromSeconds(10));
    Response<OrderStatusReply> reply = await client.GetResponseAsync<OrderStatusReply>(new GetOrderStatus(orderId), ct);
    return Results.Ok(reply.Message);
});

app.Run();
```

> **Endpoint existence & cross-database isolation:**
> - Local `BEGIN DIALOG` calls always target `'CURRENT DATABASE'` unless `EndpointRoutingOptions.RemoteBrokerInstanceGuid` is explicitly configured, so messages never route to another database with a matching service name.
> - **Point-to-point (`SendAsync`, `SendBatchAsync`, `Request`), `AlternateEndpoint`, and DLQ replay:** The target endpoint must already exist in the current database (checked in the same batch as `BEGIN DIALOG` via `sys.services` or `HAS_PERMS_BY_NAME(..., 'SERVICE', 'SEND')`, so least-privilege logins using `ProvisioningMode.None` need only `GRANT SEND ON SERVICE`, not `VIEW DEFINITION`). If missing or inaccessible, the broker returns gRPC `StatusCode.NotFound` (HTTP `404` `ProblemDetails` on Management APIs), mapped back to `EndpointNotFoundException` on clients and **never** retried as an outage. The client-facing message text contains only the endpoint name and remediation hint (never database, server, login, or permission names); server logs (`EventId 1032`) include the permission hint.
> - **Producers starting before consumers:** Pre-declare endpoints in `ServiceBroker:Endpoints` on `ServiceBroker.Net.Service`, run the idempotent provisioning script before starting producers, write through the EF Core Transactional Outbox (mixed-endpoint `Send` chunks stay merged at full throughput and split by endpoint only when `EndpointNotFoundException` occurs; multi-event `Publish` chunks split into singletons on `EndpointNotFoundException` so one undeliverable event never blocks healthy ones), schedule with `ScheduleSendAsync` (allowed for missing endpoints), or handle `EndpointNotFoundException`.
> - **Consumer batch quarantine:** When a consumer settlement `Send` fails with `EndpointNotFoundException`, all other messages in the same receive batch with a planned `Send` (not `Publish`) to that same missing target URI are quarantined to the DLQ in a single savepoint rollback round while healthy messages in the batch commit normally.
> - **Pub/Sub (`PublishAsync`, `PublishBatchAsync`, and `[sb].[sp_Publish]`):** Subscribers whose endpoint no longer exists are skipped while all live subscribers still receive the event and the publish succeeds. The `[sb].[Subscriptions]` row is preserved in case the endpoint returns, known-missing subscribers are re-checked in one batched query on the caller's transaction (so returning subscribers receive the very next event with zero TTL lag), and the broker logs a rate-limited warning (`EventId 1030`, once per minute per subscriber). When **all** matching subscribers are missing, `PublishAsync` / `PublishBatchAsync` (and consumer settlement publishes) route the event to the configured `AlternateEndpoint` (respecting `MaxAlternateRoutingHops`; `Fault<T>` events skip cleanly with `EventId 1016` if the alternate endpoint is missing; `[sb].[sp_Publish]` has no `AlternateEndpoint` and returns `@MatchedSubscribers = 0`). Only a missing local service is skipped; any other error still fails.
> - **Scheduled & recurring messages:** `ScheduleSendAsync` stays allowed when the target does not exist yet. When due and still missing, one-time scheduled messages are preserved in `[sb].[ScheduledMessages]` with `Status = Failed` (`3`) via `MarkFailedAsync` (never lost and never retried forever). Recurring schedules log `EventId 2018` and advance to the next fire time.

---

## Step 3: Consumer Worker Application

Implement `IConsumer<TMessage>`. Each delivered message executes inside a fresh DI `AsyncServiceScope`:

```csharp
using ServiceBroker.Net.Messaging;

public sealed class OrderCommandConsumer(ILogger<OrderCommandConsumer> logger)
    : IConsumer<SubmitOrder>, IConsumer<GetOrderStatus>
{
    public async Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
    {
        SubmitOrder order = context.Message;
        logger.LogInformation("Processing order {OrderId} (CorrelationId={CorrelationId})", order.OrderId, context.CorrelationId);

        // Atomic Consume-and-Forward:
        // This downstream PublishAsync buffers until ConsumeAsync succeeds and commits
        // atomically in the EXACT same SQL transaction as the incoming RECEIVE!
        // If this consumer throws or retries, buffered downstream messages are automatically discarded.
        await context.PublishAsync(
            new OrderSubmitted(order.OrderId, order.TotalAmount, DateTimeOffset.UtcNow),
            cancellationToken);
    }

    public Task ConsumeAsync(ConsumeContext<GetOrderStatus> context, CancellationToken cancellationToken = default) =>
        context.RespondAsync(new OrderStatusReply(context.Message.OrderId, "Processing"), cancellationToken);
}

public sealed class BillingEventConsumer(ILogger<BillingEventConsumer> logger) : IConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(ConsumeContext<OrderSubmitted> context, CancellationToken cancellationToken = default)
    {
        logger.LogInformation("Billing received OrderSubmitted for {OrderId}", context.Message.OrderId);
        return Task.CompletedTask;
    }
}
```

Register receive endpoints, concurrency, and retry policies in the worker's `Program.cs`:

```csharp
using System.ComponentModel.DataAnnotations;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Health;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri(
            builder.Configuration["ServiceBroker:GrpcAddress"] ?? "http://localhost:5001");
        opt.ApplicationName = "orders-worker";
    });

    // Receive endpoint for commands & requests ("orders" -> SQL queue [sb].[q_orders] + [sb].[q_orders_dlq])
    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConcurrencyLimit = 8;        // Parallel gRPC credits / SQL conversation-group workers
        ep.ReceiveBatchSize = 1;        // Increase (e.g., 10) for ultra-high throughput fast handlers
        ep.ConfigureConsumer<OrderCommandConsumer>();

        // Tier 1: Fast in-process retries (0 SQL rollbacks; buffered sends cleared between attempts)
        ep.UseImmediateRetry(r => r
            .Exponential(retryLimit: 3, minInterval: TimeSpan.FromMilliseconds(100), maxInterval: TimeSpan.FromSeconds(2))
            .Ignore<ValidationException>());

        // Tier 2: Durable SQL Server BEGIN CONVERSATION TIMER delayed redelivery (releases queue lock immediately)
        ep.UseDelayedRedelivery(r => r
            .Intervals(TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)));
    });

    // Independent Pub/Sub subscriber endpoint ("billing" automatically subscribes to OrderSubmitted in [sb].[Subscriptions])
    cfg.ReceiveEndpoint("billing", ep =>
    {
        ep.ConcurrencyLimit = 4;
        ep.ConfigureConsumer<BillingEventConsumer>();
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

var host = builder.Build();
await host.RunAsync();
```

When the worker starts, `ServiceBroker.Net.Client` automatically registers its endpoints and event subscriptions with `ServiceBroker.Net.Service`, opens credit-gated HTTP/2 `ConsumeStream` channels, sends automatic delivery lease heartbeats for long-running consumers, reconnects automatically if the broker restarts, and drains in-flight work cleanly on `SIGTERM`.

For client-side resilience (**Kill Switch**, **Circuit Breaker**, **Rate Limiting** with `FixedWindow`/`SlidingWindow`/`TokenBucket` — zero extra NuGet packages, `TimeProvider`-native) and convention-based **`ConsumerDefinition<TConsumer>`** registration, see [`src/ServiceBroker.Net.Client/README.md`](../src/ServiceBroker.Net.Client/README.md). Each resilience policy can be configured globally on `IServiceBrokerClientConfigurator` (with independent per-endpoint runtime state) or overridden/opted out via `.None()` per endpoint or consumer definition.

---

## Topic Wildcard Routing Keys, Header Routing & Alternate Endpoints

ServiceBroker.NET supports AMQP-style dot-delimited topic wildcard routing (`*` matches exactly one segment, `#` matches zero or more segments; case-sensitive), exact-value header filters (`HeaderMatchMode.All` / `HeaderMatchMode.Any`; case-insensitive keys, case-sensitive values, including read-only matching of `sb-*` system headers), combined topic + header bindings (logical `AND`), strict per-endpoint delivery deduplication, and broker-configured fallback alternate endpoints.

### 1. Publishing & Scheduling with `RoutingKey`

Set `SendContext.RoutingKey` on publishes, sends, batches, or `RecurringScheduleOptions.RoutingKey` on recurring CRON schedules. On the consumer side, read the effective key via the C# 14 extension property `ConsumeContext.RoutingKey` (`ConsumeContextRoutingExtensions`):

```csharp
// Publish with routing key and custom headers
await publisher.PublishAsync(
    new OrderSubmitted("ORD-100", 149.95m, DateTimeOffset.UtcNow),
    ctx =>
    {
        ctx.RoutingKey = "orders.eu.vip";
        ctx.Headers["x-region"] = "eu";
        ctx.Headers["x-tier"] = "vip";
    },
    ct);

// Recurring CRON publish carrying a routing key
cfg.AddRecurringPublish(
    scheduleKey: "orders:eu-heartbeat",
    cronExpression: "@hourly",
    message: new OrderSubmitted("heartbeat", 0m, DateTimeOffset.UtcNow),
    configure: opt => opt.RoutingKey = "orders.eu.heartbeat");

// Consumer reading the C# 14 extension property ConsumeContext.RoutingKey
public sealed class RegionalOrderConsumer(ILogger<RegionalOrderConsumer> logger) : IConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(ConsumeContext<OrderSubmitted> context, CancellationToken cancellationToken = default)
    {
        logger.LogInformation("Received {OrderId} (RoutingKey={RoutingKey})", context.Message.OrderId, context.RoutingKey);
        return Task.CompletedTask;
    }
}
```

### 2. Filtered Subscription Bindings (`BindRoutingKey`, `BindHeaders`, `Bind`)

Declare filtered bindings on `IReceiveEndpointConfigurator` (also available on `ITemporaryEndpointConfigurator` and inside `ConsumerDefinition<TConsumer>`). Declaring any explicit binding for `TMessage` **suppresses** the implicit unfiltered catch-all subscription for `TMessage`. Multiple bindings on the same endpoint combine with logical `OR` and are strictly deduplicated so an endpoint matching overlapping patterns receives **exactly one** copy:

```csharp
cfg.ReceiveEndpoint("eu-orders", ep =>
{
    ep.ConfigureConsumer<RegionalOrderConsumer>();

    // Topic wildcard binding (overlapping bindings are deduplicated per endpoint)
    ep.BindRoutingKey<OrderSubmitted>("orders.eu.*");
    ep.BindRoutingKey<OrderSubmitted>("orders.eu.#");
});

cfg.ReceiveEndpoint("vip-or-tsql-audit", ep =>
{
    ep.ConfigureConsumer<RegionalOrderConsumer>();

    // Header-only binding (HeaderMatchMode.All is default; HeaderMatchMode.Any matches at least one)
    ep.BindHeaders<OrderSubmitted>(
        new Dictionary<string, string> { ["x-tier"] = "vip", [ServiceBrokerHeaders.Source] = ServiceBrokerHeaders.Sources.TSql },
        HeaderMatchMode.Any);
});

cfg.ReceiveEndpoint("eu-vip-orders", ep =>
{
    ep.ConfigureConsumer<RegionalOrderConsumer>();

    // Combined binding: topic pattern AND header filters must both match
    ep.Bind<OrderSubmitted>(b => b
        .WithRoutingKey("orders.eu.*")
        .WithHeader("x-region", "eu")
        .WithHeader("x-tier", "vip")
        .WithHeaderMatchMode(HeaderMatchMode.All));
});
```

### 3. Alternate Fallback Endpoints & Typed-Consumer Gotcha

Configure `AlternateEndpoint` (global) and/or `AlternateEndpointsByMessageType` (per-URN override, bound via `SqlServerTransportOptions.BindFrom(IConfiguration)`) on `ServiceBroker.Net.Service` so publishes matching zero subscribers route to a durable fallback endpoint stamped with `sb-alternate-reason = "no-matching-subscribers"` and `sb-alternate-endpoint = <name>`:

> **Bounded hop-counter loop prevention (`sb-alternate-hops`):** Each time a message is routed to an alternate endpoint, the broker stamps `sb-alternate-reason = "no-matching-subscribers"`, `sb-alternate-endpoint = <name>`, and increments `sb-alternate-hops` (`1`, `2`, ... up to `MaxAlternateRoutingHops`, default `3`, range `1..100`). Clients automatically propagate `sb-alternate-hops` across outgoing operations issued via `ConsumeContext`, scoped DI services (`IPublishEndpoint`, `ISendEndpointProvider`, `IMessageScheduler`, `IRequestClient<T>`), `Fault<T>` publishing, and the EF Core outbox while consuming a message that carries it (normal messages carry zero extra headers). Because `sb-alternate-reason` remains `"no-matching-subscribers"` on every alternate-routed delivery, `BindHeaders` filters continue matching every hop. Once a chain reaches `MaxAlternateRoutingHops`, the broker stops alternate routing and logs `EventId 1015` — breaking direct, multi-step, cross-type, `Send`-mediated, and `Fault<T>`-mediated loops while still allowing unrelated unroutable events in the chain to reach their alternate endpoint until the limit is reached. Note that alternate routing adds up to 3 system headers (`sb-alternate-reason`, `sb-alternate-endpoint`, `sb-alternate-hops`) toward the 64-header envelope limit.
>
> **Important — Do not publish via singleton `IBus` inside consumers:** Publishing or sending through the injected singleton `IBus` inside a consumer bypasses the ambient `ConsumeContext` (just as it bypasses atomic consume-and-forward and the transactional outbox), so `sb-alternate-hops` is **not** propagated and an alternate consumer using `IBus` can loop indefinitely. Consumers — especially those attached to an `AlternateEndpoint` — should always publish/send through `ConsumeContext` or scoped `IPublishEndpoint` / `ISendEndpointProvider`.

> **Important — Typed Consumers on `AlternateEndpoint`:** When attaching a typed `IConsumer<T>` to your configured `AlternateEndpoint`, **always** bind it with `BindHeaders<T>` filtering on `ServiceBrokerHeaders.AlternateReason = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers`. Without that filter, the alternate endpoint registers an **unfiltered catch-all Pub/Sub subscription** for `T` and receives every normal publish of `T` as well!

```csharp
cfg.ReceiveEndpoint("unroutable-events", ep =>
{
    ep.ConfigureConsumer<UnroutableOrderConsumer>();
    ep.BindHeaders<OrderSubmitted>(new Dictionary<string, string>
    {
        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
    });
});
```

### 4. Testing Topic, Header & Alternate Routing in `ITestHarness`

`ServiceBroker.Net.Testing` shares `SubscriptionRouteMatcher` with the broker service and mirrors `AlternateEndpoint` and `AlternateEndpointsByMessageType` on `TestHarnessOptions`:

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

---

## Batch Consumers (`IConsumer<Batch<T>>`)

Implement `IConsumer<Batch<TMessage>>` to collect up to `MessageLimit` messages (or flush when `TimeLimit` elapses or during graceful shutdown) while preserving broker-held SQL transaction durability and delivery lease heartbeating:

```csharp
builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://broker.internal:5001"));

    bus.ReceiveEndpoint("telemetry-ingest", ep =>
    {
        ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
        {
            batch.MessageLimit = 50;                      // Default: 100 (valid: 1..1000)
            batch.TimeLimit = TimeSpan.FromSeconds(1);    // Default: 1s (valid: > 0 and <= 30s)
            batch.ConcurrencyLimit = 2;                   // Default: 1 (valid: 1..64)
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

Batch endpoints opt into broker pipelined delivery via the additive protobuf field `allow_pipelined_batch_delivery = 7` on `ConsumeStreamInit` (defaults to `false`, leaving non-batch streams unchanged). SQL Server schema stays at **`CurrentSchemaVersion = 3`** with zero new tables, queues, DDL grants, or Monitoring WebUI changes. See [`src/ServiceBroker.Net.Client/README.md`](../src/ServiceBroker.Net.Client/README.md) for validation rules, outgoing buffer semantics, and [`docs/operations-runbook.md`](./operations-runbook.md) for credit/worker/transaction-log sizing.

---

## Temporary / Per-Instance Fan-Out Endpoints

Use `TemporaryEndpoint(...)` when every running replica of a service needs its own isolated copy of published broadcast events (for example, in-memory cache invalidation or live configuration reload):

```csharp
builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("https://broker.internal:5001");
        opt.ApplicationName = "catalog-api";
    });

    // Generates deterministic tmp-cache-sync-{hash12} per ClientInstanceId
    bus.TemporaryEndpoint("cache-sync", ep =>
    {
        ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2); // Default: 5 minutes
        ep.EnableDeadLetterQueue = false;                // Default: false for transient fan-out
        ep.PublishFaults = false;
        ep.ConfigureConsumer<CacheInvalidatedConsumer>();
    });
});
```

On graceful shutdown, the client drains in-flight messages, closes `ConsumeStream`, and calls `UnregisterEndpoint` so the broker tears down subscriptions, dialogs, and SQL objects cleanly without `WITH CLEANUP`. Crashed instances are reaped automatically once `TtlAfterDisconnect` expires. In the Monitoring WebUI (`/`), ephemeral endpoints appear in a dedicated **Ephemeral Fan-Out Endpoints** panel separate from durable queues, with UTC expiry, remaining TTL, owner instance ID, and DLQ status.

---

## Message Scheduling & Cancellation (`IMessageScheduler`)

Schedule durable delayed sends and publishes directly via `IBus` (singleton), scoped `IMessageScheduler`, `ConsumeContext` inside `IConsumer<T>`, or by setting `SendContext.ScheduledEnqueueTime`. Backed natively by SQL Server `BEGIN CONVERSATION TIMER` on `[sb].[q_scheduler]` with zero polling:

```csharp
// 1. Schedule & cancel via IBus (singleton) or scoped IMessageScheduler
ScheduledMessageHandle sendHandle = await bus.ScheduleSendAsync(
    "orders",
    TimeSpan.FromMinutes(15),
    new SubmitOrder("ORD-42", "CUST-7", 89.50m));

ScheduledMessageHandle publishHandle = await bus.SchedulePublishAsync(
    DateTimeOffset.UtcNow.AddHours(1),
    new OrderSubmitted("ORD-42", 89.50m, DateTimeOffset.UtcNow));

bool cancelled = await bus.CancelScheduledAsync(sendHandle.TokenId);

// 2. Transparent scheduling via SendContext.ScheduledEnqueueTime
ISendEndpoint orders = await endpoints.GetSendEndpointAsync("orders");
await orders.SendAsync(
    new SubmitOrder("ORD-43", "CUST-7", 25.00m),
    ctx => ctx.ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddMinutes(5));

// 3. Atomic consume-and-schedule inside IConsumer<T> (commits on DeliveryAck)
public async Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken ct = default)
{
    await context.SchedulePublishAsync(
        TimeSpan.FromMinutes(30),
        new OrderSubmitted(context.Message.OrderId, context.Message.TotalAmount, DateTimeOffset.UtcNow),
        cancellationToken: ct);
}
```

---

## Recurring CRON Scheduling (`IRecurringMessageScheduler`)

Declare durable, zero-polling recurring CRON schedules backed natively by SQL Server `BEGIN CONVERSATION TIMER` dialogs on `[sb].[q_scheduler]` (Schema v4 `[sb].[RecurringSchedules]`). Upserts are **idempotent across multi-replica deployments** (`UPDLOCK, HOLDLOCK`) and preserve any operator pause (`IsPaused = 1`).

> **Origin Ownership:** Schedules registered via gRPC (`AddRecurringSend`/`AddRecurringPublish` or `IRecurringMessageScheduler`) carry `RecurringScheduleOrigin.Grpc` and remain immutable from the WebUI (`Edit` hidden; `PUT` returns `403`). Schedules created in the Monitoring WebUI or `POST /api/v1/recurring` carry `RecurringScheduleOrigin.Manual` (`UpsertRecurringSchedule` fails with `FailedPrecondition` if targeting a manual key). Operational controls (`Pause`, `Resume`, `Trigger Now`, `Delete`) work for both origins.

### Startup Declarations (`AddRecurringSend` / `AddRecurringPublish`)

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://broker.internal:5001"));

    // 5-field standard CRON (minute hour dom month dow) — idempotently upserted on host start
    cfg.AddRecurringSend(
        scheduleKey: "orders:nightly-reconcile",
        endpointName: "orders",
        cronExpression: "0 2 * * *",
        message: new ReconcileOrders("all"),
        configure: opt =>
        {
            opt.TimeZoneId = "America/New_York"; // IANA or Windows timezone ID (default: "UTC")
            opt.MisfirePolicy = RecurringMisfirePolicy.FireOnceIfMissed;
            opt.TimeToLive = TimeSpan.FromHours(1);
            opt.PartitionKey = "reconcile";
            opt.Headers["x-job-tier"] = "billing";
        });

    // 6-field CRON (leading seconds) or @ macro (@hourly, @daily, @midnight, @weekly, @monthly, @yearly, @annually)
    cfg.AddRecurringPublish(
        scheduleKey: "metrics.heartbeat",
        cronExpression: "*/30 * * * * *",
        message: new HeartbeatTick("scheduler"));
});
```

Startup declarations validate `ScheduleKey` (`^[a-zA-Z0-9][a-zA-Z0-9._:\-]{0,127}$`), `CronExpression`, `TimeZoneId`, `TimeToLive`, and duplicate keys fail-fast at configuration build time, then execute during `ServiceBrokerClientHostedService.StartAsync` (including 0-endpoint producer-only hosts, logging `EventId 9001`).

### Runtime Lifecycle Management (`IRecurringMessageScheduler`)

`IRecurringMessageScheduler` is registered as a **`Singleton`** automatically by `AddServiceBrokerClient(...)` (separate from `IBus`):

```csharp
public sealed class BillingAdminService(IRecurringMessageScheduler scheduler)
{
    public async Task ManageAsync(CancellationToken ct)
    {
        RecurringScheduleHandle sendHandle = await scheduler.UpsertRecurringSendAsync(
            "billing:daily-invoice",
            endpointName: "billing",
            cronExpression: "@daily",
            message: new GenerateDailyInvoices(),
            configure: opt =>
            {
                opt.TimeZoneId = "Europe/Copenhagen";
                opt.MisfirePolicy = RecurringMisfirePolicy.SkipMissed;
            },
            cancellationToken: ct);

        RecurringScheduleHandle pubHandle = await scheduler.UpsertRecurringPublishAsync(
            "catalog:cache-warm",
            cronExpression: "0 */15 * * * *",
            message: new WarmCatalogCache(),
            cancellationToken: ct);

        bool paused = await scheduler.PauseRecurringAsync(sendHandle.ScheduleKey, ct);
        Guid? triggeredMessageId = await scheduler.TriggerRecurringNowAsync(sendHandle.ScheduleKey, ct); // Works while paused too
        bool resumed = await scheduler.ResumeRecurringAsync(sendHandle.ScheduleKey, ct);
        bool deleted = await scheduler.DeleteRecurringAsync(pubHandle.ScheduleKey, ct);
    }
}
```

### CRON Syntax, Timezones, DST & Misfire Policies

- **Syntax (`CronExpression`):** Zero-dependency pure C# 14 parser supporting 5-field (`min hour dom month dow`), 6-field with leading seconds (`sec min hour dom month dow`), `*`, `,`, `-`, `/`, named months (`JAN`–`DEC`), named days-of-week (`SUN`–`SAT`, `0`/`7` = Sunday), POSIX DOM/DOW OR semantics, and macros (`@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, `@hourly`).
- **DST Safety:** Spring-forward invalid local wall times shift forward to the exact DST transition instant (coalescing in-gap ticks so a daily job is never skipped). Fall-back ambiguous local wall times fire **once** on the first chronological occurrence (never double-firing).
- **Misfire Policies (`RecurringMisfirePolicy`):** Triggered only when `nowUtc - storedNextFireUtc > RecurringMisfireGracePeriod` (default `00:01:00`, avoiding false misfires from normal 1–2s SQL timer granularity):
  - `SkipMissed` *(default)*: Skips dispatch, advances `NextFireTimeUtc` strictly after `nowUtc`, re-arms the timer, and increments `servicebroker.recurring.misfires_skipped`.
  - `FireOnceIfMissed`: Dispatches exactly once now (tagged `servicebroker.recurring.trigger_kind = "misfire_catchup"`), advances `NextFireTimeUtc` strictly after `nowUtc`, and re-arms the timer.
- **Per-Firing Headers & Metadata:** Every fired message receives a fresh UUIDv7 `MessageId`, updated `SentAt`/`ExpiresAt` (from `TimeToLive`), `sb-recurring-schedule-key`, and `sb-recurring-fire-time-utc`.

### Virtual-Time Unit Testing (`ITestHarness` + `FakeTimeProvider`)

```csharp
var fakeTime = new FakeTimeProvider(DateTimeOffset.Parse("2026-03-08T06:55:00Z")); // US spring-forward morning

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
    opt => opt.TimeZoneId = "America/New_York");

Assert.AreEqual(1, harness.GetActiveRecurringScheduleCount());
fakeTime.Advance(TimeSpan.FromMinutes(10)); // Fires at the exact DST transition instant (07:00:00Z)
Assert.IsTrue(await harness.Consumed.AnyAsync<RunDailyReport>());
```

---

## Automatic `Fault<T>` Event Publishing & Lifecycle Observers

Enable opt-in `Fault<TMessage>` publishing globally or per endpoint/`ConsumerDefinition<T>` to react asynchronously when non-RPC consumers fail terminally and route to the DLQ—committed in the **same SQL Server transaction** as the dead-letter write—and attach lightweight singleton lifecycle observers:

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("http://localhost:5001");
        opt.PublishFaults = true; // Opt-in default: false
    });

    // Singleton DI-registered lifecycle observers (deduplicated via TryAddEnumerable)
    cfg.AddBusObserver<TelemetryBusObserver>();
    cfg.AddReceiveObserver<TelemetryReceiveObserver>();
    cfg.AddConsumeObserver<TelemetryConsumeObserver>();
    cfg.AddSendObserver<TelemetrySendObserver>();
    cfg.AddPublishObserver<TelemetryPublishObserver>();

    cfg.ReceiveEndpoint("fault-alerts", ep =>
    {
        ep.ConfigureConsumer<SubmitOrderFaultConsumer>(); // IConsumer<Fault<SubmitOrder>>
        ep.ConfigureConsumer<CatchAllFaultConsumer>();    // IConsumer<Fault>
    });
});

// Dynamic runtime observer subscription (thread-safe, idempotent IDisposable)
using IDisposable subscription = bus.ConnectConsumeObserver(new DiagnosticConsumeObserver());
```

See [`src/ServiceBroker.Net.Client/README.md`](../src/ServiceBroker.Net.Client/README.md) for `PublishFaults` precedence, stack-trace redaction (`IncludeStackTraceInDeadLetters`), polymorphic `IConsumer<Fault<TBase>>`, and observer exception isolation.

---

## T-SQL Native Publish & Send Bridge (`[sb].[sp_Send]` & `[sb].[sp_Publish]`)

SQL Server 2022+, 2025, and Azure SQL Managed Instance (`COMPATIBILITY_LEVEL >= 160`) workloads—including stored procedures, triggers, ERP systems, and ETL batches—can enqueue canonical `MessageEnvelope` v1.0 UTF-8 JSON messages directly into `.NET 10` gRPC consumers inside the caller's ambient SQL transaction with zero polling tables.

- Both procedures run `WITH EXECUTE AS OWNER` with zero dynamic SQL and require only `GRANT EXECUTE` via the least-privilege `[sb_sql_producer]` role (see [DBA & Operations Runbook](./operations-runbook.md#9-t-sql-native-producer-onboarding-sb_sql_producer-schema-v5)).
- Multi-byte Unicode payloads (CJK, currency symbols, emojis) are encoded safely to UTF-8 without BOM regardless of the database's default collation.
- **Validation Error Catalog (`THROW 51001`–`51013`, State `1`):**
  - `51001` / `51002`: Invalid `@TargetEndpoint` format (`^[a-z0-9][a-z0-9_-]{0,63}$`) or unknown target service URI in `sys.services`.
  - `51003`: Invalid `@MessageType` (must be a lowercase `urn:` identifier, max 256 chars, no CLR markers).
  - `51004` / `51005` / `51006`: Invalid `@PayloadJson`, non-object `@HeadersJson`, or non-string/oversized header entry (key `<= 256`, value `<= 4096`).
  - `51007` / `51008`: Reserved `sb-*` header spoofing or total headers (caller + system) exceeding `64`.
  - `51009` / `51010` / `51011`: `@TimeToLiveSeconds <= 0`, blank `@SourceEndpoint`, or UTF-8 encoded envelope exceeding `MaxMessageSizeBytes`.
  - `51012`: Invalid `@RoutingKey` (must be `NULL`/empty or dot-delimited `[a-zA-Z0-9_-]` segments, max 255 chars, max 64 segments, no wildcards `*`/`#` or leading/trailing/consecutive dots).
  - `51013`: Timed out acquiring the shared subscription registration lock (`sys.sp_getapplock`) inside `[sb].[sp_Publish]`.

### 1. ERP Stored Procedure — Point-to-Point `[sb].[sp_Send]`

Full signature: `@TargetEndpoint`, `@MessageType`, `@PayloadJson`, `@MessageId OUTPUT`, `@CorrelationId`, `@PartitionKey`, `@HeadersJson`, `@TimeToLiveSeconds`, `@SourceEndpoint`, `@RoutingKey`, `@CausationId`, `@ConversationId`.

```sql
CREATE OR ALTER PROCEDURE [erp].[sp_SubmitOrderFromErp]
    @OrderId NVARCHAR(64),
    @TotalAmount DECIMAL(18, 2),
    @CorrelationId UNIQUEIDENTIFIER = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @payload NVARCHAR(MAX) = JSON_OBJECT(
        'orderId': @OrderId,
        'totalAmount': @TotalAmount
    );
    DECLARE @messageId UNIQUEIDENTIFIER;

    EXEC [sb].[sp_Send]
        @TargetEndpoint = N'orders',
        @MessageType = N'urn:message:orders:submit-order:v1',
        @PayloadJson = @payload,
        @MessageId = @messageId OUTPUT,
        @CorrelationId = @CorrelationId,
        @PartitionKey = @OrderId,
        @SourceEndpoint = N'erp-orders';

    SELECT @messageId AS [MessageId];
END;
GO
```

### 2. Transactional `AFTER INSERT` Trigger — Multicast `[sb].[sp_Publish]` (`COMMIT` vs `ROLLBACK`)

Full signature: `@MessageType`, `@PayloadJson`, `@MessageId OUTPUT`, `@CorrelationId`, `@PartitionKey`, `@HeadersJson`, `@TimeToLiveSeconds`, `@SourceEndpoint`, `@RoutingKey`, `@MatchedSubscribers OUTPUT`, `@CausationId`, `@ConversationId`.

Because `[sb].[sp_Publish]` enlists in the caller's ambient transaction (and never writes to `[sb].[TSqlDialogPool]` on warm slots or calls `END CONVERSATION`), events deliver atomically on `COMMIT` and disappear cleanly with zero leaked dialogs on `ROLLBACK`. Since Schema v6, `[sb].[sp_Publish]` also evaluates `[sb].[fn_MatchRoutingKey]` and SQL Server 2022 `OPENJSON` header filters (`MatchAllHeaders = 1` / `0`, including `sb-source = "tsql"` matching) directly against `[sb].[Subscriptions]`, deduplicating target services in ascending order and returning the exact `@MatchedSubscribers` count:

```sql
CREATE OR ALTER TRIGGER [erp].[tr_Orders_AfterInsert_Publish]
ON [erp].[Orders]
AFTER INSERT
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @OrderId NVARCHAR(64), @TotalAmount DECIMAL(18, 2);
    DECLARE @payload NVARCHAR(MAX), @messageId UNIQUEIDENTIFIER, @matched INT;

    DECLARE cur CURSOR LOCAL FAST_FORWARD FOR
        SELECT [OrderId], [TotalAmount]
        FROM inserted
        ORDER BY [OrderId] ASC;

    OPEN cur;
    FETCH NEXT FROM cur INTO @OrderId, @TotalAmount;

    WHILE @@FETCH_STATUS = 0
    BEGIN
        SET @payload = JSON_OBJECT(
            'orderId': @OrderId,
            'totalAmount': @TotalAmount
        );
        DECLARE @headers NVARCHAR(MAX) = JSON_OBJECT('x-region': N'eu', 'x-tier': N'vip');
        SET @messageId = NULL;

        EXEC [sb].[sp_Publish]
            @MessageType = N'urn:message:orders:order-submitted:v1',
            @PayloadJson = @payload,
            @MessageId = @messageId OUTPUT,
            @PartitionKey = @OrderId,
            @HeadersJson = @headers,
            @SourceEndpoint = N'erp-orders-trigger',
            @RoutingKey = N'orders.eu.created',
            @MatchedSubscribers = @matched OUTPUT;

        FETCH NEXT FROM cur INTO @OrderId, @TotalAmount;
    END;

    CLOSE cur;
    DEALLOCATE cur;
END;
GO
```

### 3. ETL Batch — `@PartitionKey`, `@TimeToLiveSeconds`, `@HeadersJson`, `@RoutingKey`, `@CausationId` & `@ConversationId`

```sql
DECLARE @messageId UNIQUEIDENTIFIER;
DECLARE @causationId UNIQUEIDENTIFIER = NEWID();
DECLARE @conversationId UNIQUEIDENTIFIER = NEWID();
DECLARE @payload NVARCHAR(MAX) = JSON_OBJECT('orderId': N'ORD-ETL-42', 'totalAmount': 129.95);
DECLARE @headers NVARCHAR(MAX) = JSON_OBJECT('x-batch-id': N'etl-20261227', 'x-region': N'eu-west');

EXEC [sb].[sp_Send]
    @TargetEndpoint = N'orders',
    @MessageType = N'urn:message:orders:submit-order:v1',
    @PayloadJson = @payload,
    @MessageId = @messageId OUTPUT,
    @PartitionKey = N'tenant-eu',
    @HeadersJson = @headers,
    @TimeToLiveSeconds = 3600,
    @SourceEndpoint = N'nightly-etl',
    @RoutingKey = N'orders.eu.bulk',
    @CausationId = @causationId,
    @ConversationId = @conversationId;
```

### 4. `.NET 10` Consumer Inspecting `ServiceBrokerHeaders.Source`

```csharp
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

public sealed class OrderCommandConsumer(ILogger<OrderCommandConsumer> logger) : IConsumer<SubmitOrder>
{
    public Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
    {
        bool fromTSql = context.Headers.TryGetValue(ServiceBrokerHeaders.Source, out string? source)
            && string.Equals(source, ServiceBrokerHeaders.Sources.TSql, StringComparison.Ordinal);

        if (fromTSql)
        {
            context.Headers.TryGetValue(ServiceBrokerHeaders.RoutingKey, out string? routingKey);
            logger.LogInformation(
                "Received T-SQL originated order {OrderId} (RoutingKey={RoutingKey}, PartitionKey={PartitionKey})",
                context.Message.OrderId,
                routingKey,
                context.PartitionKey);
        }

        return Task.CompletedTask;
    }
}
```

---

## Step 4: Fast In-Memory Unit Testing (`ServiceBroker.Net.Testing`)

Test consumers, publishers, filters, retries, upcasters, and request clients through the real `ServiceBroker.Net.Client` pipeline with zero Docker or SQL Server dependencies:

```csharp
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Testing;

var services = new ServiceCollection();
services.AddServiceBrokerTestHarness(cfg =>
{
    cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<OrderCommandConsumer>());
    cfg.ReceiveEndpoint("billing", ep => ep.ConfigureConsumer<BillingEventConsumer>());
});

await using ServiceProvider sp = services.BuildServiceProvider();
ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

ISendEndpoint orders = await harness.Bus.GetSendEndpointAsync("orders");
await orders.SendAsync(new SubmitOrder("ORD-1", "CUST-9", 49.95m));

IConsumerTestHarness<OrderCommandConsumer> consumerHarness = harness.GetConsumerHarness<OrderCommandConsumer>();
Assert.IsTrue(await consumerHarness.Consumed.AnyAsync<SubmitOrder>(m => m.OrderId == "ORD-1"));
Assert.IsTrue(await harness.Consumed.AnyAsync<OrderSubmitted>(m => m.OrderId == "ORD-1"));
```

See [`src/ServiceBroker.Net.Testing/README.md`](../src/ServiceBroker.Net.Testing/README.md) for virtual `TimeProvider` delayed-retry testing, overriding an existing `AddServiceBrokerClient(...)` registration, poison-message simulation, and raw corrupt-envelope injection.

> **Missing endpoints in `ITestHarness`:** `TestHarnessOptions.RequireRegisteredEndpoints` defaults to `false` so existing unit tests can send to unregistered endpoints and assert `harness.Sent`. Set `harness.RequireRegisteredEndpoints = true` to mirror production `EndpointNotFoundException` behavior on unregistered `Send`, `Request`, and `AlternateEndpoint` targets.

---

## Optional: Transactional Outbox & Consumer Inbox (`ServiceBroker.Net.EntityFrameworkCore`)

To eliminate dual-writes between your application's own database and ServiceBroker.NET (strictly inside your app's `DbContext`, never inside `[sb]`, per `ADR-011` / `ADR-001`), map `OutboxMessages` and `InboxStates` and enable the EF Core outbox/inbox middleware:

```csharp
// In your domain DbContext.OnModelCreating:
modelBuilder.AddServiceBrokerOutboxInboxEntities();

// In Program.cs:
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://localhost:5001"));

    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o =>
    {
        o.UseBusOutbox();  // Scoped IPublishEndpoint / ISendEndpointProvider write to OutboxMessages; singleton IBus bypasses
        o.UseSqlServer();  // Or UsePostgres(), UseGenericPolling(), AutoDetect (default), UseLockStrategy<T>()
    });

    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConfigureConsumer<OrderCommandConsumer>();
        ep.UseEntityFrameworkInbox<OrdersDbContext>(); // Deduplicates by (MessageId, EndpointName); zero double-send
    });
});
```

Inside `UseEntityFrameworkInbox<TDbContext>()`, downstream `context.*` and DI-injected `IPublishEndpoint` / `ISendEndpointProvider` calls write exclusively to `OutboxMessages` (zero piggybacked sends/publishes on `DeliveryAck`), while `context.RespondAsync(...)` remains buffered on `DeliveryAck`. See [`src/ServiceBroker.Net.EntityFrameworkCore/README.md`](../src/ServiceBroker.Net.EntityFrameworkCore/README.md) and [`src/ServiceBroker.Net.Outbox.Abstractions/README.md`](../src/ServiceBroker.Net.Outbox.Abstractions/README.md) for full details.

---

## Optional: Sagas & State Machines (`ServiceBroker.Net.Sagas`)

Model long-running workflows with compile-time-generic state machines, durable timeouts, fork-join `CompositeEvent`, parameterized `CorrelateBy`, and atomic Saga + Outbox + Inbox commits:

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://localhost:5001"));
    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o => o.UseBusOutbox());
    cfg.UseEntityFrameworkInbox<OrdersDbContext>();

    cfg.AddSagaStateMachine<OrderStateMachine, OrderState>()
        .EntityFrameworkRepository<OrderState, OrdersDbContext>(); // or .InMemoryRepository()

    cfg.ConfigureEndpoints(); // single shared convention endpoint (e.g. "order")
});
```

See [`src/ServiceBroker.Net.Sagas/README.md`](../src/ServiceBroker.Net.Sagas/README.md) for the complete `OrderStateMachine` quickstart, DSL reference, scheduling/stale-token protection, `PartitionKey = CorrelationId` ordering guidance, observability (`9001`–`9010`), and `ITestHarness` testing.

---

## Optional: `.NET Aspire` Hosting Integration (`ServiceBroker.Net.Aspire.Hosting`)

Orchestrate SQL Server (with idempotent `ENABLE_BROKER`), the `ServiceBroker.Net.Service` container, readiness probes (`/health/ready`), and OpenTelemetry OTLP export from a workload-free `.NET Aspire` AppHost while keeping `ServiceBroker.Net.Client` completely zero-SQL and zero-Aspire:

```csharp
// AppHost/Program.cs
IResourceBuilder<SqlServerDatabaseResource> sqlDb = builder
    .AddSqlServer("sql")
    .AddDatabase("servicebroker-db", databaseName: "ServiceBroker");

IResourceBuilder<ServiceBrokerResource> broker = builder
    .AddServiceBroker("servicebroker", sqlDb)
    .WithManagementReadOnly(false);

builder.AddDotnetProject("publisher-api", "../PublisherApi/PublisherApi.csproj")
    .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
    .WithExternalHttpEndpoints()
    .WithReference(broker)
    .WaitFor(broker);
```

In client services (`PublisherApi` / `OrderWorker`), bind the injected `ConnectionStrings:servicebroker` gRPC endpoint via `options.UseServiceAddressFromConfiguration(builder.Configuration)`. See [`src/ServiceBroker.Net.Aspire.Hosting/README.md`](../src/ServiceBroker.Net.Aspire.Hosting/README.md) for the full fluent API reference (`WithProvisioningMode`, `WithApiKeyAuth` / `WithApiKeyHash`, `WithPayloadInspection`, `configureEnableBrokerScript`) and [`samples/ServiceBroker.Net.Aspire/README.md`](../samples/ServiceBroker.Net.Aspire/README.md) for the runnable end-to-end sample.

---

## Optional: TestBench Stack (E2E REST API & MCP Server for AI Agents)

For non-production staging, E2E testing, and AI-assisted debugging, the repository includes **`ServiceBroker.Net.TestBench`**—a separate non-production Linux container exposing both an OpenAPI REST API (`/api/testbench/...`) and a **Streamable HTTP MCP server** (`/mcp`):

```bash
# 1. Start SQL Server and create the guarded TestBench database (sb_test_e2e) with Service Broker enabled
MSSQL_SA_PASSWORD="ServiceBroker!Dev2026" \
  docker compose -f deploy/docker-compose.service.yml --profile local-sql up -d mssql

docker compose -f deploy/docker-compose.service.yml exec -T mssql \
  /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "ServiceBroker!Dev2026" -C \
  -Q "IF DB_ID('sb_test_e2e') IS NULL BEGIN CREATE DATABASE [sb_test_e2e]; ALTER DATABASE [sb_test_e2e] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE; END"

# 2. Point ServiceBroker.Net.Service at the same sb_test_e2e database and start the full TestBench stack
MSSQL_SA_PASSWORD="ServiceBroker!Dev2026" \
SERVICEBROKER_SQL_CONNECTION="Server=mssql,1433;Database=sb_test_e2e;User Id=sa;Password=ServiceBroker!Dev2026;Encrypt=True;TrustServerCertificate=True;Max Pool Size=128;" \
  docker compose -f deploy/docker-compose.service.yml -f deploy/docker-compose.testbench.yml --profile local-sql up -d --build
```

- **TestBench MCP Endpoint (Streamable HTTP):** `http://localhost:5100/mcp`
- **MCP Tools:** `get_pipeline_overview`, `query_sql_broker_dmvs`, `peek_dlq`, `seed_test_messages`, `configure_test_consumer`, `get_captured_deliveries`, `replay_dlq`, `inject_guarded_fault` *(destructive SQL actions are guarded by `TestBench__AllowedTestDatabasePrefix=sb_test_`)*

> Never deploy `ServiceBroker.Net.TestBench` to production environments.

### Run the Automated End-to-End Tests

```bash
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=E2E
```

> `TestCategory=E2E` (`E2E01`–`E2E05`) spins up self-contained Testcontainers on random ephemeral ports and exercises SQL Server 2022, `ServiceBroker.Net.Service`, and `ServiceBroker.Net.TestBench` end to end—so it runs cleanly whether or not `docker-compose.quickstart.yml` is active.

### Connect Claude CLI to the TestBench MCP Server

With the quickstart stack running, register the TestBench **Streamable HTTP MCP server** (`http://localhost:5100/mcp`) with the Claude Code CLI (`claude`):

```bash
claude mcp add --transport http servicebroker-testbench http://localhost:5100/mcp
claude mcp list
```

Then start `claude` and try prompts such as:

1. **End-to-End Flow & SQL DMV Inspection** *(exercises `configure_test_consumer`, `seed_test_messages`, `get_captured_deliveries`, `query_sql_broker_dmvs`)*:
   > Configure a succeeding test consumer on `demo-orders`, seed a batch of 5 messages to `demo-orders`, verify all 5 deliveries were captured, and inspect the SQL Service Broker DMVs to confirm there are zero pending transmission errors or leaked open dialogs.

2. **Dead-Letter Queue (DLQ) & Replay Drill** *(exercises `configure_test_consumer`, `seed_test_messages`, `peek_dlq`, `replay_dlq`, `get_captured_deliveries`)*:
   > Configure `demo-dlq` to fail always, seed 2 messages to `demo-dlq`, peek its dead-letter queue to inspect the fault metadata, switch `demo-dlq` back to succeeding, replay the DLQ, and confirm both messages arrive.

### Tear Down

```bash
docker compose -f deploy/docker-compose.quickstart.yml down -v
claude mcp remove servicebroker-testbench   # optional cleanup if registered
```

---

## Building & Running Tests from Source

Requires the **`.NET 10` SDK** (and Docker for Integration / E2E / Performance tests):

```bash
# Verify formatting (matches CI & .editorconfig)
dotnet format ServiceBroker.Net.slnx --verify-no-changes

# Build Release (0 warnings, warnings-as-errors enabled)
dotnet build ServiceBroker.Net.slnx --configuration Release

# Fast zero-dependency Unit tests (< 15s)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Unit

# Real SQL Server 2022 Integration tests (Testcontainers.MsSql)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Integration

# Full Containerized Docker E2E tests (Service + TestBench + MSSQL + MCP)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=E2E

# Performance & Soak verification suite (latency, throughput, scale-out, soak)
dotnet test src/ServiceBroker.Net.Tests --configuration Release --filter TestCategory=Performance
```
