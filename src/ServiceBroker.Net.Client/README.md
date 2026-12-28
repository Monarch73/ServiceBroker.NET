# ServiceBroker.Net.Client

Zero-SQL **gRPC HTTP/2 Client SDK** for [**ServiceBroker.NET**](https://github.com/Monarch73/ServiceBroker.NET)—a `.NET 10`, **MIT-licensed** durable messaging broker powered natively by **Microsoft SQL Server Service Broker**.

Application services referencing `ServiceBroker.Net.Client` hold **zero SQL Server credentials**, **zero `Microsoft.Data.SqlClient` dependencies**, and communicate exclusively over HTTP/2 gRPC with a running [`ServiceBroker.Net.Service`](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/configuration-and-security-reference.md#devops-quickstart-running-servicebrokernetservice) container.

## Key Features

- **Zero SQL Credentials in Apps:** Only `ServiceBroker.Net.Service` talks to SQL Server; clients connect over gRPC (port `5001`).
- **Temporary / Per-Instance Fan-Out Endpoints:** Register ephemeral per-replica endpoints via `TemporaryEndpoint(...)` with deterministic SHA-256 `tmp-{prefix}-{hash12}` slugs, configurable disconnect TTL and optional DLQ, graceful shutdown unregister, `ValidateOnly` fail-fast validation, and cardinality-safe `"tmp:*"` metrics.
- **Topic Wildcard & Header Routing:** Bind endpoints with `BindRoutingKey<TMessage>`, `BindHeaders<TMessage>` (`All`/`Any`), or combined `Bind<TMessage>` (`ISubscriptionBindingConfigurator`), publish with `SendContext.RoutingKey` / `RecurringScheduleOptions.RoutingKey`, and read the effective key via C# 14 `ConsumeContext.RoutingKey`.
- **Familiar Ergonomics:** `IBus`, `IMessageScheduler`, `IRecurringMessageScheduler`, `ISendEndpointProvider`, `IPublishEndpoint`, `IRequestClient<TRequest>`, and `IConsumer<TMessage>` with focused DI lifetimes.
- **Native Message Scheduling & Cancellation:** Schedule one-shot commands/events via `IMessageScheduler`, `IBus`, `ConsumeContext`, or `SendContext.ScheduledEnqueueTime`, and declare recurring CRON schedules via `IRecurringMessageScheduler` (`AddRecurringSend` / `AddRecurringPublish`). Backed by native SQL Server `BEGIN CONVERSATION TIMER` on the broker with zero table polling, DST-safe timezones, atomic consume-and-schedule via `DeliveryAck.downstream_schedules`, and deadlock-free cancellation.
- **Strict Ordering & Parallelism:** Optional `PartitionKey` guarantees FIFO delivery per entity (via SQL conversation groups) while scaling horizontally across keys.
- **Atomic Consume-and-Forward:** `context.SendAsync` / `context.PublishAsync` called inside a consumer commit atomically in the exact same SQL `RECEIVE` transaction on `ACK`—and discard cleanly on retry or failure.
- **Broker-Durable Batch Consumers (`IConsumer<Batch<T>>`):** Collect up to `MessageLimit` messages per invocation (flushed on `MessageLimit`, `TimeLimit`, or `Shutdown`) via `ConfigureBatchConsumer<TConsumer, TMessage>(...)` or automatic `IConsumer<Batch<T>>` discovery with pre-batch poison isolation, delivery lease heartbeating, outgoing buffer atomicity, and opt-in pipelined delivery (`allow_pipelined_batch_delivery = 7`).
- **Four-Tier Reliability:** Fast in-process immediate retries (`UseImmediateRetry`), durable SQL `DialogTimer` delayed redelivery (`UseDelayedRedelivery`), automatic poison-message quarantine, and native Dead-Letter Queues (DLQs).
- **Client Resilience & `ConsumerDefinition<T>`:** Per-endpoint `Kill Switch` (credit-flow pause/single-probe recovery), `Circuit Breaker` (`CircuitBreakerOpenException` fast-fail), zero-dependency `TimeProvider`-native `Rate Limiting` (`FixedWindow`, `SlidingWindow`, `TokenBucket`), and convention-based `ConsumerDefinition<TConsumer>` discovery with deterministic precedence.
- **Automatic `Fault<T>` Event Publishing & Lifecycle Observers:** Opt-in `Fault<TMessage>` and catch-all `Fault` events committed atomically with terminal DLQ routing (with `urn:fault:{innerUrn}` URNs, secret scrubbing, and fault-of-fault suppression), plus five exception-isolated singleton lifecycle observers (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`).
- **Observability & Health Built In:** W3C OpenTelemetry trace propagation (`ServiceBroker.Net`), `System.Diagnostics.Metrics` counters/histograms, and ASP.NET Core `AddServiceBrokerClientHealthCheck()`.

## Installation

```bash
dotnet add package ServiceBroker.Net.Client
```

> `ServiceBroker.Net.Abstractions` is automatically installed as a transitive dependency. For shared DTO/contract-only projects (e.g., `MyCompany.Contracts.csproj`), install **`ServiceBroker.Net.Abstractions`** directly so contract libraries remain free of gRPC/Protobuf dependencies.

### Prerequisites

- **`.NET 10`** (`net10.0`)
- A running [**`ServiceBroker.Net.Service`**](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/configuration-and-security-reference.md#devops-quickstart-running-servicebrokernetservice) broker connected to SQL Server 2022 / 2025 or Azure SQL Managed Instance (`COMPATIBILITY_LEVEL >= 160`).

### Namespace Quick Reference

| Package | Namespace | Purpose |
| :--- | :--- | :--- |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client` | `AddServiceBrokerClient(...)` DI extensions, client runtime & `IServiceBrokerHostedService` marker |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Configuration` | Client options, retry/redelivery, `IKillSwitchConfigurator`, `ICircuitBreakerConfigurator`, `IRateLimitConfigurator`, `RateLimitAlgorithm`, `ISubscriptionBindingConfigurator`, `IConsumerDefinition`, `ConsumerDefinition<TConsumer>`, `ITemporaryEndpointConfigurator`, receive endpoint configurators (including `BindRoutingKey`, `BindHeaders`, `Bind`, `ConfigureConsumer(Type)`), and `IServiceBrokerClientServiceConfigurator` (including `AddConsumer(Type, IConsumerDefinition?)`) |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Health` | Health check integration for broker gRPC connectivity and Kill Switch `Paused`/`Degraded` reporting |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Extensibility` | Additive provider seams (`IBrokerOutgoingSink` with `TryRemoveScheduled`, `IBrokerConsumeOutgoingScope` with `ClearBufferedOutgoing()`, `IBrokerEnvelopePreparer` with `PrepareScheduleSendAsync` / `PrepareSchedulePublishAsync`, `IRawBrokerTransportDispatcher` with `ScheduleRawAsync`, `PreparedOutgoingEnvelope` with `ScheduleTokenId` & `ScheduledEnqueueTimeUtc`, `BrokerOutgoingOperationKind`) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Messaging` | `IBus`, `IMessageScheduler`, `ScheduledMessageHandle`, `IRecurringMessageScheduler`, `CronExpression`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleOrigin`, `RecurringScheduleHandle`, `RecurringScheduleKeyValidator`, `IConsumer<TMessage>`, `Batch<TMessage>`, `BatchCompletionMode`, `BatchOptions`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `Fault`, `Fault<TMessage>`, `ReceiveContext`, and `I*Observer` interfaces |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Protocol` | `MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`, `SendContext` (`ScheduledEnqueueTime`, `DestinationEndpoint`), `ServiceBrokerHeaders`, `[MessageType]` |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Exceptions` | `RequestTimeoutException`, `RequestFaultException`, `MessageSerializationException`, `CircuitBreakerOpenException`, `BrokerAuthenticationException`, `BrokerAuthorizationException`, `TemporaryEndpointLimitExceededException`, `ServiceBrokerException` |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Diagnostics` | OpenTelemetry `ActivitySource` (`ServiceBroker.Net`) & metrics |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Management` | Management REST API & diagnostics DTOs |

## Quickstart

### 1. Define Message Contracts

Annotate message contracts with a stable URN via `[MessageType]` (no CLR assembly-qualified names are sent on the wire):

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

### 2. Publisher / Sender (ASP.NET Core API or Producer)

Register the client in `Program.cs` and inject `ISendEndpointProvider`, `IPublishEndpoint`, or `IBus`:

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

// Point-to-point command with strict per-order FIFO ordering
app.MapPost("/orders", async (SubmitOrder cmd, ISendEndpointProvider endpoints, CancellationToken ct) =>
{
    ISendEndpoint ordersQueue = await endpoints.GetSendEndpointAsync("orders", ct);
    await ordersQueue.SendAsync(
        cmd,
        ctx =>
        {
            ctx.PartitionKey = cmd.OrderId;
            ctx.TimeToLive = TimeSpan.FromMinutes(30);
        },
        ct);

    return Results.Accepted($"/orders/{cmd.OrderId}");
});

// Atomic multi-message batch (single SQL transaction)
app.MapPost("/orders/batch", async (IReadOnlyList<SubmitOrder> commands, ISendEndpointProvider endpoints, CancellationToken ct) =>
{
    ISendEndpoint ordersQueue = await endpoints.GetSendEndpointAsync("orders", ct);
    await ordersQueue.SendBatchAsync(commands, ctx => ctx.PartitionKey = ctx.Message.OrderId, ct);
    return Results.Accepted();
});

// Pub/Sub event broadcast to all subscribed endpoints
app.MapPost("/orders/{orderId}/notify", async (string orderId, IPublishEndpoint publisher, CancellationToken ct) =>
{
    await publisher.PublishAsync(new OrderSubmitted(orderId, 149.95m, DateTimeOffset.UtcNow), ct);
    return Results.Ok();
});

// Asynchronous Request / Response
app.MapGet("/orders/{orderId}/status", async (string orderId, IBus bus, CancellationToken ct) =>
{
    IRequestClient<GetOrderStatus> client = bus.CreateRequestClient<GetOrderStatus>("orders", TimeSpan.FromSeconds(10));
    Response<OrderStatusReply> reply = await client.GetResponseAsync<OrderStatusReply>(new GetOrderStatus(orderId), ct);
    return Results.Ok(reply.Message);
});

app.Run();
```

### 3. Consumer Worker

Implement `IConsumer<TMessage>` (each delivery runs inside a fresh DI `AsyncServiceScope`):

```csharp
using ServiceBroker.Net.Messaging;

public sealed class OrderCommandConsumer(ILogger<OrderCommandConsumer> logger)
    : IConsumer<SubmitOrder>, IConsumer<GetOrderStatus>
{
    public async Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
    {
        SubmitOrder order = context.Message;
        logger.LogInformation("Processing order {OrderId} (CorrelationId={CorrelationId})", order.OrderId, context.CorrelationId);

        // Atomic Consume-and-Forward: commits in the same SQL transaction as the incoming RECEIVE
        await context.PublishAsync(
            new OrderSubmitted(order.OrderId, order.TotalAmount, DateTimeOffset.UtcNow),
            cancellationToken);
    }

    public Task ConsumeAsync(ConsumeContext<GetOrderStatus> context, CancellationToken cancellationToken = default) =>
        context.RespondAsync(new OrderStatusReply(context.Message.OrderId, "Processing"), cancellationToken);
}
```

Register receive endpoints, concurrency, and retry policies in your worker host:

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

    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConcurrencyLimit = 8; // Concurrent credit-gated gRPC deliveries
        ep.ReceiveBatchSize = 1; // Increase (e.g., 10) for ultra-high throughput fast handlers
        ep.ConfigureConsumer<OrderCommandConsumer>();

        // Tier 1: Fast in-process retries (no SQL rollback; buffered sends reset per attempt)
        ep.UseImmediateRetry(r => r
            .Exponential(retryLimit: 3, minInterval: TimeSpan.FromMilliseconds(100), maxInterval: TimeSpan.FromSeconds(2))
            .Ignore<ValidationException>());

        // Tier 2: Durable SQL DialogTimer delayed redelivery
        ep.UseDelayedRedelivery(r => r
            .Intervals(TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)));
    });
});

builder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

var host = builder.Build();
await host.RunAsync();
```

## Topic Wildcard Routing Keys & Header Routing

Declare AMQP-style dot-delimited topic patterns (`*` = 1 segment, `#` = 0+ segments; case-sensitive) and exact-value header filters (`HeaderMatchMode.All` / `HeaderMatchMode.Any`; case-insensitive keys, case-sensitive values, including `sb-*` system headers) directly on `IReceiveEndpointConfigurator` (also supported on `ITemporaryEndpointConfigurator` and `ConsumerDefinition<TConsumer>`). Declaring any explicit binding for `TMessage` suppresses the implicit unfiltered catch-all binding for `TMessage`, and overlapping bindings on the same endpoint are deduplicated to a single delivery:

```csharp
// Publishing & recurring scheduling with RoutingKey
await publisher.PublishAsync(
    new OrderSubmitted("ORD-100", 149.95m, DateTimeOffset.UtcNow),
    ctx =>
    {
        ctx.RoutingKey = "orders.eu.vip";
        ctx.Headers["x-region"] = "eu";
        ctx.Headers["x-tier"] = "vip";
    },
    ct);

cfg.AddRecurringPublish(
    scheduleKey: "orders:eu-heartbeat",
    cronExpression: "@hourly",
    message: new OrderSubmitted("heartbeat", 0m, DateTimeOffset.UtcNow),
    configure: opt => opt.RoutingKey = "orders.eu.heartbeat");

// Subscribing with BindRoutingKey, BindHeaders, and combined Bind (AND)
cfg.ReceiveEndpoint("eu-vip-orders", ep =>
{
    ep.ConfigureConsumer<OrderSubmittedConsumer>();
    ep.BindRoutingKey<OrderSubmitted>("orders.eu.*");
    ep.BindHeaders<OrderSubmitted>(
        new Dictionary<string, string> { ["x-tier"] = "vip" },
        HeaderMatchMode.All);
    ep.Bind<OrderSubmitted>(b => b
        .WithRoutingKey("orders.eu.#")
        .WithHeader("x-region", "eu")
        .WithHeaderMatchMode(HeaderMatchMode.Any));
});
```

> **Tip for `AlternateEndpoint` Consumers:** When attaching a typed `IConsumer<T>` to a broker-configured `AlternateEndpoint`, bind it with `ep.BindHeaders<T>(new Dictionary<string, string> { [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers });` so it does not register an unfiltered catch-all subscription.

See the [Developer Guide](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/developer-guide.md#topic-wildcard-routing-keys-header-routing--alternate-endpoints) for full validation rules, T-SQL `[sb].[sp_Publish]` matching, and `AlternateEndpoint` configuration.

## Resilience (Kill Switch, Circuit Breaker & Rate Limiting)

`ServiceBroker.Net.Client` provides three composable, `TimeProvider`-native resilience primitives configurable globally on `IServiceBrokerClientConfigurator` (each receive endpoint maintains independent runtime state) or overridden per endpoint on `IReceiveEndpointConfigurator` (each supports `.None()` to opt out):

### Recommended Pipeline Ordering

```text
KillSwitch (outermost via gRPC credit flow)
  └─> ImmediateRetry (Tier 1 in-process)
        └─> RateLimit (outside AsyncServiceScope; lease heartbeater active)
              └─> ConsumeFilters (global FIFO -> endpoint FIFO)
                    └─> CircuitBreaker (fast-fails via CircuitBreakerOpenException)
                          └─> Consumer (IConsumer<TMessage>.ConsumeAsync)
```

- **Kill Switch (`UseKillSwitch`):** Tracks final per-delivery outcomes in a sliding window. When tripped (`Closed -> Open`), it withholds gRPC `GrantCredits` frames so unpulled messages stay safely in SQL Server with zero DLQ storms. After `RestartTimeout`, it transitions `Open -> HalfOpen` and grants **1 probe credit**; a probe `ACK` restores full concurrency (`Closed`), while a tracked failure re-opens the timer (`Open`). Straggler deliveries settling during `HalfOpen` do not prematurely resolve the probe.
- **Rate Limiter (`UseRateLimit`):** Zero-dependency `TimeProvider`-native limiter supporting `FixedWindow`, `SlidingWindow`, and `TokenBucket`. Permit acquisition occurs **before** creating `AsyncServiceScope` (so app DB transactions are never held while waiting) and **skips** acquisition when the circuit breaker is already `Open`. After settlement, credit replenishment awaits `WaitForCapacityAsync` so excess backlog stays queued in SQL Server while `DeliveryLeaseHeartbeater` prevents silent lease expiry.
- **Circuit Breaker (`UseCircuitBreaker`):** Runs **inside** `IConsumeFilter`s so observers and EF Core Inbox roll back cleanly. While `Open`, deliveries throw `CircuitBreakerOpenException(endpointName, retryAfter)` immediately without invoking the consumer. After `ResetInterval`, strictly one concurrent probe executes in `HalfOpen`.
- **Exception Filtering & Retries:** `Ignore<T>` always precedes `Handle<T>`. `OutOfMemoryException` and `MessageSerializationException` are never matched/tracked. By default, Tier 1 `UseImmediateRetry` skips `CircuitBreakerOpenException` (unless explicitly configured with `.Handle<CircuitBreakerOpenException>()`), while Tier 2 `UseDelayedRedelivery` accepts it so messages defer via SQL `DialogTimer`.
- **Startup Guardrail (`EventId 5009`):** If a rate limit combined with `ConcurrencyLimit > 1` produces an estimated worst-case initial burst wait `((ConcurrencyLimit - 1) / permitsPerSecond) > 30s`, `ServiceBrokerClientHostedService` logs a `Warning` (`EventId 5009`).

```csharp
using System.ComponentModel.DataAnnotations;
using ServiceBroker.Net.Client;

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://localhost:5001"));

    // Global defaults (each endpoint gets its own independent runtime state)
    cfg.UseKillSwitch(ks => ks
        .SetActivationThreshold(10)
        .SetTripThreshold(0.15)
        .SetRestartTimeout(TimeSpan.FromMinutes(1))
        .SetTrackingPeriod(TimeSpan.FromMinutes(1))
        .Ignore<ValidationException>());

    cfg.UseCircuitBreaker(cb =>
    {
        cb.ActiveThreshold = 5;
        cb.TripThreshold = 0.15;
        cb.ResetInterval = TimeSpan.FromMinutes(1);
        cb.TrackingPeriod = TimeSpan.FromMinutes(1);
    });

    // Shorthand configures SlidingWindow with 4 segments
    cfg.UseRateLimit(rateLimit: 100, interval: TimeSpan.FromSeconds(1));

    cfg.ReceiveEndpoint("payments", ep =>
    {
        ep.ConcurrencyLimit = 8;
        ep.ConfigureConsumer<PaymentConsumer>();

        // Per-endpoint algorithm override
        ep.UseRateLimit(rl => rl.TokenBucket(
            tokenLimit: 20,
            tokensPerPeriod: 5,
            replenishmentPeriod: TimeSpan.FromSeconds(1)));
    });

    cfg.ReceiveEndpoint("health-pings", ep =>
    {
        ep.ConfigureConsumer<PingConsumer>();

        // Opt out of global policies on this endpoint
        ep.UseKillSwitch(ks => ks.None());
        ep.UseCircuitBreaker(cb => cb.None());
        ep.UseRateLimit(rl => rl.None());
    });
});
```

### Option Defaults (`ServiceBrokerClientDefaults`)

| Policy | Option | Default |
| :--- | :--- | :--- |
| **Kill Switch** | `ActivationThreshold` | `10` |
| **Kill Switch** | `TripThreshold` | `0.15` (`15%`) |
| **Kill Switch** | `RestartTimeout` | `TimeSpan.FromMinutes(1)` |
| **Kill Switch** | `TrackingPeriod` | `TimeSpan.FromMinutes(1)` |
| **Circuit Breaker** | `ActiveThreshold` | `5` |
| **Circuit Breaker** | `TripThreshold` | `0.15` (`15%`) |
| **Circuit Breaker** | `ResetInterval` | `TimeSpan.FromMinutes(1)` |
| **Circuit Breaker** | `TrackingPeriod` | `TimeSpan.FromMinutes(1)` |
| **Rate Limit** | Algorithm (`UseRateLimit(rateLimit, interval)`) | `RateLimitAlgorithm.SlidingWindow` |
| **Rate Limit** | `segmentsPerWindow` | `4` |

### Health Check & Stream State Behavior

When a receive endpoint's Kill Switch trips or probes, its stream transitions to `EndpointStreamState.Paused` **without** decrementing `servicebroker.grpc.streams.active`. `ServiceBrokerClientHealthCheck` reports:

- **`Healthy`:** All receive endpoints are `Connected` (or there are zero receive endpoints).
- **`Degraded`:** At least one endpoint is `Paused` or partially `Connected`, with `endpoint:{name} = "Paused"` and `endpoint:{name}:killSwitch = "Open"` or `"HalfOpen"` in the health-check `Data` dictionary.
- **`Unhealthy`:** Zero endpoints are `Connected` and zero are `Paused`.

### Structured Log Event IDs (`5001`–`5009`)

| EventId | Name | Level | Meaning |
| :---: | :--- | :--- | :--- |
| `5001` | `KillSwitchTripped` | `Warning` | Kill Switch transitioned `Closed -> Open` |
| `5002` | `KillSwitchProbing` | `Information` | Kill Switch transitioned `Open -> HalfOpen` (1 probe credit) |
| `5003` | `KillSwitchClosed` | `Information` | Probe succeeded; Kill Switch restored `Closed` |
| `5004` | `KillSwitchProbeFailed` | `Warning` | Probe failed; Kill Switch re-opened |
| `5005` | `CircuitBreakerOpened` | `Warning` | Circuit Breaker transitioned `Closed`/`HalfOpen -> Open` |
| `5006` | `CircuitBreakerHalfOpen` | `Information` | Circuit Breaker transitioned `Open -> HalfOpen` |
| `5007` | `CircuitBreakerClosed` | `Information` | Circuit Breaker probe succeeded; restored `Closed` |
| `5008` | `RateLimitWaitThrottled` | `Debug` | Delivery waited for a rate-limit permit |
| `5009` | `RateLimitConcurrencyWarning` | `Warning` | High `ConcurrencyLimit` + strict rate limit (`> 30s` estimated burst wait) |

## Convention-Based Consumer Configuration (`ConsumerDefinition<T>`)

Subclass `ConsumerDefinition<TConsumer>` to co-locate endpoint naming, concurrency, resilience policies, and endpoint-scoped consume filters alongside your consumer:

```csharp
using ServiceBroker.Net.Client.Configuration;

public sealed class OrderCommandConsumerDefinition : ConsumerDefinition<OrderCommandConsumer>
{
    public OrderCommandConsumerDefinition()
    {
        EndpointName = "orders";
        ConcurrentMessageLimit = 8;
    }

    protected override void ConfigureConsumer(IReceiveEndpointConfigurator endpointConfigurator)
    {
        endpointConfigurator.UseImmediateRetry(r => r.Interval(3, TimeSpan.FromMilliseconds(200)));
        endpointConfigurator.UseKillSwitch(ks => ks
            .SetActivationThreshold(10)
            .SetTripThreshold(0.25)
            .SetRestartTimeout(TimeSpan.FromSeconds(30)));
        endpointConfigurator.UseCircuitBreaker(cb => cb.ActiveThreshold = 5);
        endpointConfigurator.UseRateLimit(50, TimeSpan.FromSeconds(1));
        endpointConfigurator.AddConsumeFilter<OrderAuditFilter>();
    }
}
```

Register definitions explicitly or via assembly scanning before calling `ConfigureEndpoints()`:

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://localhost:5001"));

    // Explicit registration (overrides any scanned definition for OrderCommandConsumer):
    cfg.AddConsumer<OrderCommandConsumer, OrderCommandConsumerDefinition>();

    // Or automatic assembly scanning (discovers both IConsumer<T> and ConsumerDefinition<T>):
    // cfg.AddConsumers(typeof(OrderCommandConsumer).Assembly);

    cfg.ConfigureEndpoints();
});
```

- **Precedence:** `Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint(...)` (matching explicit `ReceiveEndpoint` callbacks execute after the definition with zero duplicate filters).
- **DI Filter Registration:** Endpoint consume filters added inside `ConsumerDefinition<T>` or `ConfigureEndpoints()` are automatically registered as `Scoped` via `TryAddScoped`.
- **Fail-Fast Validation:** Definitions require a public parameterless constructor (they run before `IServiceProvider` is built). Duplicate distinct scanned definitions for the same consumer, invalid `EndpointName`, or `ConcurrentMessageLimit < 1` throw `ServiceBrokerConfigurationException`.

## Batch Consumers (`IConsumer<Batch<T>>`)

Use `IConsumer<Batch<TMessage>>` for bulk database writes, search indexing, analytics ingestion, or batched outbound HTTP calls while preserving broker-held SQL transaction durability and delivery lease safety.

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://broker.internal:5001"));

    cfg.ReceiveEndpoint("telemetry-ingest", ep =>
    {
        ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
        {
            batch.MessageLimit = 50;                      // Default: 100 (1..1000)
            batch.TimeLimit = TimeSpan.FromSeconds(1);    // Default: 1s (> 0 and <= 30s)
            batch.ConcurrencyLimit = 2;                   // Default: 1 (1..64)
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

### Registration, Discovery & Precedence

- **Explicit Fluent Registration:** `IReceiveEndpointConfigurator.ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null)` binds `TConsumer`, registers it as `Scoped`, subscribes the endpoint to `TMessage`'s wire URN, and captures `BatchOptions`.
- **Automatic Discovery:** `AddConsumer<T>()`, `AddConsumers(...)`, `ConfigureConsumer<T>()`, `ConsumerDefinition<TConsumer>`, and `ConfigureEndpoints()` automatically detect `IConsumer<Batch<TMessage>>` implementations using `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType`.
- **Precedence:** `BatchOptions` defaults (`MessageLimit = 100`, `TimeLimit = 1s`, `ConcurrencyLimit = 1`) `< ConsumerDefinition<TConsumer> < Explicit ReceiveEndpoint(...)`.
- **Polymorphic & Fault Batches:** `IConsumer<Batch<Fault<T>>>` and polymorphic `IConsumer<Batch<TBase>>` are supported; nested `Batch<Batch<T>>` is rejected with `ServiceBrokerConfigurationException`.

### Validation, Mixing Rules & Credit Sizing

- **Bounds (`ClientConfigurationValidator`):**
  - `MessageLimit`: `1..1000` (`ServiceBrokerClientDefaults.MaxBatchMessageLimit`).
  - `TimeLimit`: `> TimeSpan.Zero` and `<= 30s` (`ServiceBrokerClientDefaults.MaxBatchTimeLimit`).
  - `ConcurrencyLimit`: `1..64` (`ServiceBrokerClientDefaults.MaxBatchConcurrencyLimit`).
  - `EffectiveInitialCredits`: `<= 4096` (`ServiceBrokerClientDefaults.MaxBatchTotalCredits`).
- **Mixing Rules (Per Endpoint):**
  - Mixing single `IConsumer<T>` and batch `IConsumer<Batch<T>>` for the **same** `MessageTypeUrn` throws `ServiceBrokerConfigurationException`.
  - Binding two distinct `IConsumer<Batch<T>>` types to the **same** `MessageTypeUrn` throws `ServiceBrokerConfigurationException`.
  - Mixing distinct message types (e.g., `IConsumer<Batch<A>>` + `IConsumer<Batch<B>>`, or `IConsumer<Batch<A>>` + `IConsumer<C>`) on one endpoint is allowed.
- **Stream Credits & Opt-In Pipelining:**
  - Endpoints with batch consumers automatically set `ConsumeStreamInit.allow_pipelined_batch_delivery = true` (field `7`, leaving non-batch streams unchanged).
  - `EffectiveInitialCredits = Math.Max(ConcurrencyLimit, sum(MessageLimit * BatchConcurrencyLimit))`.
  - `EffectiveReceiveBatchSize = Math.Clamp(Math.Max(ReceiveBatchSize, max(MessageLimit)), 1, MaxReceiveBatchSize)`.
  - If `EffectiveInitialCredits > ServiceBrokerClientDefaults.DefaultMaxClientCreditsPerStream` (`256`), startup logs `Warning` **`EventId 8003`** (`BatchCreditsExceedDefaultServerLimit`). Configure `MaxClientCreditsPerStream` on `ServiceBroker.Net.Service` accordingly; otherwise the broker rejects the stream open with `InvalidArgument`.

### Flush Triggers, Disconnects & Outgoing Buffer Semantics

- **Flush Triggers (`BatchDeliveryCollector` / `StreamBatchCoordinator`):**
  - `BatchCompletionMode.MessageLimit`: flushes immediately when `MessageLimit` items arrive, preserving arrival order.
  - `BatchCompletionMode.TimeLimit`: flushes a partial batch after `TimeLimit` elapses via `TimeProvider.CreateTimer`.
  - `BatchCompletionMode.Shutdown`: flushes any buffered partial batch immediately during graceful host shutdown (`StopAsync` / `DrainRequest`) or `ServerDraining` before `CompleteRequestsAsync`.
  - **Abrupt Stream Disconnect:** Buffered items from a dropped gRPC stream are discarded immediately with timers and heartbeats cancelled; zero stale settlements are sent on the reconnected stream.
- **Concurrency & Credits:** A per-binding `SemaphoreSlim(BatchOptions.ConcurrencyLimit)` bounds concurrent batch invocations. Credits replenish strictly **after** items settle (never on buffer enqueue).
- **Pre-Batch Per-Item Isolation (`PrepareBatchCandidateAsync`):** Envelope/payload deserialization failures (`DeserializationFailed`), expired TTLs (`ExpiredMessagePolicy`), unhandled message types (`UnhandledMessagePolicy`), and `ExpectsResponse == true` RPC deliveries (rejected with `RequestFault` containing `NotSupportedException`) settle immediately per item and replenish 1 credit without poisoning or delaying healthy items in the batch.
- **Outgoing Buffer Semantics (`ClientBatchConsumeContext<TMessage>`):**
  - Downstream `SendAsync` / `PublishAsync` / `ScheduleSendAsync` / `SchedulePublishAsync` called on an individual item `ConsumeContext<TMessage>` attach to **that item's** `DeliveryAck`.
  - Downstream calls made on the **batch** `ConsumeContext<Batch<TMessage>>` attach to the **last item's** `DeliveryAck` (settled after items `0..N-2`).
  - `RespondAsync` on the batch context throws `NotSupportedException`.
  - On Tier 1 retry or terminal failure, **all** item outgoing buffers are cleared before retry or NACK so zero duplicate outgoing messages escape.

### Resilience, Faults & Observer Interop

- **Kill Switch (`KillSwitchCoordinator.RecordBatchOutcomeAndGetCreditsToGrant`):** Records **1** logical batch outcome per invocation while accurately holding or restoring all `N` stream credits with zero credit leaks.
- **Circuit Breaker, Rate Limiter & Filters:** Execute cleanly across each batch invocation (`AsyncServiceScope` is created fresh per batch attempt; FIFO `IConsumeFilter`s wrap `CircuitBreakerGate` -> `IConsumer<Batch<TMessage>>.ConsumeAsync`).
- **Tier 1 / Tier 2 / Tier 4 & `Fault<T>`:** Throwing inside `IConsumer<Batch<TMessage>>` triggers Tier 1 immediate retry over the same batch items (logging `EventId 8002`). On terminal failure, each item settles individually using its own `RedeliveryAttempt` (Tier 2 `DelayedRedelivery` or Tier 4 `DeadLetter`), emitting atomic per-item `Fault<TMessage>` events when `PublishFaults == true`.
- **Observers:** `IReceiveObserver` fires once per broker delivery; `IConsumeObserver` fires once per batch consumer attempt.

### Structured Log Event IDs (`8001`–`8003`)

| EventId | Name | Level | Meaning |
| :---: | :--- | :--- | :--- |
| `8001` | `BatchFlushed` | `Debug` | Batch flushed for consumer execution with `BatchSize`, `MessageTypeUrn`, `EndpointName`, and `CompletionMode` |
| `8002` | `BatchImmediateRetryScheduled` | `Warning` | Batch consumer failed; all item buffers cleared and Tier 1 immediate retry scheduled across the same batch items |
| `8003` | `BatchCreditsExceedDefaultServerLimit` | `Warning` | Batch endpoint `EffectiveInitialCredits` exceeds default server `MaxClientCreditsPerStream` (`256`) |

## Temporary / Per-Instance Fan-Out Endpoints

Use `TemporaryEndpoint(...)` when every running replica of an application needs its own isolated copy of published broadcast events (for example, local cache invalidation, configuration reload, or live push fan-out).

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("https://broker.internal:5001");
        opt.ApplicationName = "catalog-api";
    });

    // Explicit prefix -> deterministic tmp-cache-sync-{instanceHash12}
    cfg.TemporaryEndpoint("cache-sync", ep =>
    {
        ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2); // Default: 5 minutes (valid: 1s..24h)
        ep.EnableDeadLetterQueue = false;                // Default: false for transient fan-out
        ep.PublishFaults = false;
        ep.ConfigureConsumer<CacheInvalidatedConsumer>();
    });

    // Default prefix overload -> uses ServiceBrokerClientOptions.ApplicationName
    cfg.TemporaryEndpoint(ep =>
    {
        ep.ConfigureConsumer<ConfigReloadConsumer>();
    });
});
```

- **`ITemporaryEndpointConfigurator` (`: IReceiveEndpointConfigurator`):**
  - `TtlAfterDisconnect` (default `5 min`, valid `1s..24h` via `ServiceBrokerClientDefaults.MinTemporaryEndpointTtl` / `MaxTemporaryEndpointTtl`): lease duration after disconnect before the broker may reap the orphaned endpoint (server clamps values above `MaxTemporaryEndpointTtl`).
  - `EnableDeadLetterQueue` (default `false`): when `false`, no paired `_dlq` SQL queue/service is created; terminal dead-letters skip DLQ writes cleanly on the broker while still honoring `CustomErrorEndpoint` and `PublishFaults`.
- **Deterministic SHA-256 Slug Generation (`TemporaryEndpointSlugGenerator`):**
  - Slugs are materialized in `BuildSnapshot()` **after** `BuildAndValidateOptions()` resolves `ApplicationName` and `ClientInstanceId`, so `TemporaryEndpoint(...)` may be called before or after `UseBrokerService(...)`.
  - Format: `tmp-{sanitizedPrefix}-{instanceHash12}` (`<= 64` chars), where `instanceHash12` is the first 12 lowercase hex chars of `SHA256(ClientInstanceId)`.
  - Raw prefixes are lowercased, non-`[a-z0-9_-]` characters collapse to `'-'`, redundant leading `tmp-`/`tmp_` segments are stripped, and empty inputs fall back to `"ep"`. Prefixes longer than 47 characters are deterministically truncated with an 8-char SHA-256 prefix hash (`tmp-{truncated}-{prefixHash8}-{instanceHash12}`) to prevent collisions while keeping SQL queue names well below SQL Server's 128-character limit.
  - Duplicate resolved slugs or collisions with durable `ReceiveEndpoint` names throw `ServiceBrokerConfigurationException`.
- **`ConsumerDefinition<T>` & `PublishFaults` Interop:** Consumers bound inside `TemporaryEndpoint` inherit `ConsumerDefinition<T>` defaults (concurrency, retries, resilience, `PublishFaults`) unless explicitly overridden on the temporary endpoint configurator, without `ConsumerDefinition<T>.EndpointName` clobbering the temporary slug or temporary flags. Calling `ConfigureEndpoints()` will not create duplicate durable queues for consumers already bound to a temporary endpoint.
- **Graceful Shutdown Unregister:** During `ServiceBrokerClientHostedService.StopAsync`, the client drains in-flight deliveries, closes `ConsumeStream`, and then calls `UnregisterEndpointAsync` (`ClientLogEventIds.TemporaryEndpointUnregistered = 7001` on success, `TemporaryEndpointUnregisterFailed = 7002` warning on failure).
- **`ValidateOnly` Fail-Fast Behavior:** When the broker runs with `ProvisioningMode = ValidateOnly` or `None` and `AllowTemporaryEndpointDdl = false`, `RegisterEndpoint` returns gRPC `FailedPrecondition`. The client logs `ClientLogEventIds.TemporaryEndpointValidationRejected = 7003` (`Error`) and maps the rejection to `ServiceBrokerConfigurationException` so startup fails fast instead of retrying indefinitely. Reaching the broker's `MaxTemporaryEndpoints` cap maps gRPC `ResourceExhausted` to `TemporaryEndpointLimitExceededException`.
- **Cardinality-Safe Metrics:** All client OpenTelemetry metrics collapse temporary endpoint names to `ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel` (`"tmp:*"`), while `Activity` spans and structured logs retain the actual slug.

### Structured Log Event IDs (`7001`–`7003`)

| EventId | Name | Level | Meaning |
| :---: | :--- | :--- | :--- |
| `7001` | `TemporaryEndpointUnregistered` | `Information` | Temporary endpoint unregistered gracefully during shutdown |
| `7002` | `TemporaryEndpointUnregisterFailed` | `Warning` | Graceful `UnregisterEndpoint` RPC failed (orphan reaper will clean up after TTL) |
| `7003` | `TemporaryEndpointValidationRejected` | `Error` | Broker rejected temporary endpoint provisioning (`ValidateOnly`/`None` with `AllowTemporaryEndpointDdl = false`) |

## Automatic `Fault<T>` Event Publishing

When enabled, non-RPC consumer failures that terminate at the Dead-Letter Queue (exhausting Tier 1 immediate retries and Tier 2 delayed redeliveries, or throwing a non-retryable exception) automatically attach a sanitized `Fault<TMessage>` event to `DeliveryNack.fault_publishes` so `ServiceBroker.Net.Service` commits the DLQ entry and multicast `Fault<TMessage>` event inside **one SQL Server transaction**.

### Opt-In & Precedence

`PublishFaults` defaults to `false` (zero fault events built or sent). Effective policy resolves with deterministic precedence:

```text
Global Defaults (ServiceBrokerClientOptions.PublishFaults)
  < ConsumerDefinition<TConsumer>.PublishFaults
    < Explicit ReceiveEndpoint (IReceiveEndpointConfigurator.PublishFaults)
```

Both per-endpoint opt-in (`true`) and opt-out (`false`) are supported:

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("http://localhost:5001");
        opt.PublishFaults = false;                   // Global default (false)
        opt.IncludeStackTraceInDeadLetters = false;  // Keep false in production
    });

    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.PublishFaults = true;                     // Per-endpoint opt-in
        ep.ConfigureConsumer<OrderCommandConsumer>();
    });

    cfg.ReceiveEndpoint("fault-alerts", ep =>
    {
        ep.ConfigureConsumer<SubmitOrderFaultConsumer>(); // IConsumer<Fault<SubmitOrder>>
        ep.ConfigureConsumer<OrderEventFaultConsumer>();  // IConsumer<Fault<IOrderEvent>> (polymorphic)
        ep.ConfigureConsumer<CatchAllFaultConsumer>();    // IConsumer<Fault> (catch-all)
    });
});
```

- **Subscribing to faults:**
  - `IConsumer<Fault<SubmitOrder>>` receives the strongly typed `Fault<SubmitOrder>` with `Message`, `FaultId`, `FaultedMessageId`, `Timestamp`, `FaultedMessageTypes`, `Exceptions`, and `Host`.
  - `IConsumer<Fault<TBase>>` receives polymorphic fault projections when the concrete faulted message type is registered in `MessageTypeRegistry`.
  - `IConsumer<Fault>` acts as a catch-all alerting consumer matching `Fault.MessageTypeUrn` (`"urn:message:servicebroker.net:fault:v1"`).
- **Redaction & secret scrubbing:** `FaultExceptionInfo.StackTrace` is `null` by default and populated **only** when `ServiceBrokerClientOptions.IncludeStackTraceInDeadLetters` is `true` (scrubbed via `SensitiveDataRedactor.ScrubSecrets`). Exception messages are always scrubbed and truncated to `2048` characters; exception chains (`InnerException` and `AggregateException.InnerExceptions`) flatten up to depth `16`. (`IncludeExceptionDetailsInFaults` remains scoped to Request/Response RPC replies.)
- **Trace & header propagation:** Published fault envelopes propagate `CorrelationId`, `CausationId`, `ConversationId`, `PartitionKey`, W3C `traceparent`/`tracestate`, `sb-original-message-id`, `sb-original-endpoint`, and `sb-message-kind = "fault"`.
- **Graceful size/serialization fallback:** If building or serializing `Fault<TMessage>` exceeds `MaxMessageSizeBytes` or fails serialization, the client logs `EventId 6002` (`FaultEventBuildFailed`), invokes `IPublishObserver.PublishFaultAsync`, and still dead-letters cleanly without `fault_publishes`.
- **Fault-of-fault suppression:** Terminal failures inside `IConsumer<Fault<T>>` or `IConsumer<Fault>` never emit secondary fault events (`EventId 6003`, `FaultOfFaultSuppressed`); they dead-letter directly.

## Lifecycle Observers

Five async lifecycle observer interfaces provide lightweight, zero-overhead hooks across the client pipeline (all callbacks have default no-op implementations so you only override what you need):

- **`IBusObserver`:** `PreStartAsync`, `PostStartAsync`, `StartFaultedAsync`, `PreStopAsync`, `PostStopAsync`, `StopFaultedAsync` (including 0-endpoint send-only clients).
- **`IReceiveObserver`:** `PreReceiveAsync`, `PostReceiveAsync`, `ReceiveFaultAsync` (once per broker delivery with `ReceiveContext.Elapsed`).
- **`IConsumeObserver`:** `PreConsumeAsync<TMessage>`, `PostConsumeAsync<TMessage>`, `ConsumeFaultAsync<TMessage>` (once per consumer execution attempt, including Tier 1 retries).
- **`ISendObserver`:** `PreSendAsync<TMessage>`, `PostSendAsync<TMessage>`, `SendFaultAsync<TMessage>` (with `SendContext.DestinationEndpoint` populated for sends/requests, plus responses and scheduled sends).
- **`IPublishObserver`:** `PrePublishAsync<TMessage>`, `PostPublishAsync<TMessage>`, `PublishFaultAsync<TMessage>` (including batch, scheduled, and `Fault<TMessage>` publishes).

### Registration, Lifetime & Zero Circular DI

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("http://localhost:5001"));

    // Deduplicated Singleton registration via TryAddEnumerable
    cfg.AddBusObserver<TelemetryBusObserver>();
    cfg.AddReceiveObserver<TelemetryReceiveObserver>();
    cfg.AddConsumeObserver<TelemetryConsumeObserver>();
    cfg.AddSendObserver<TelemetrySendObserver>();
    cfg.AddPublishObserver<TelemetryPublishObserver>();
});

// Or connect/disconnect dynamically at runtime (thread-safe, idempotent IDisposable)
using IDisposable sub = bus.ConnectConsumeObserver(new DiagnosticConsumeObserver());
```

- **Strictly `Singleton` lifetime:** Scoped per-message middleware remains `IConsumeFilter` / `ISendFilter` / `IPublishFilter`. Direct `services.AddSingleton<I*Observer, ...>()` registrations are also discovered automatically.
- **Zero circular DI:** Dynamic connections are stored in `BrokerObserverRegistry` (zero DI observer dependencies), while `BrokerObserverHub` resolves DI-registered observers lazily once—so observers may safely inject `IBus` in their constructors.
- **Lock-free hot path & exception isolation:** Dispatch reads immutable snapshots via `Volatile.Read` (zero allocations when no observers are registered). Exceptions thrown by any observer (other than `OutOfMemoryException`) are caught per observer, secret-scrubbed, logged at `Warning` (`EventId 6004`, `ObserverCallbackFaulted`), and counted in `servicebroker.observers.errors` (`servicebroker.observer.kind`) without interrupting messaging or skipping subsequent observers.

### Structured Log Event IDs (`6001`–`6004`)

| EventId | Name | Level | Meaning |
| :---: | :--- | :--- | :--- |
| `6001` | `FaultEventPublished` | `Information` | `Fault<T>` event(s) attached to a dead-letter `DeliveryNack` settlement |
| `6002` | `FaultEventBuildFailed` | `Warning` | Failed to build/serialize `Fault<T>` (e.g., exceeds `MaxMessageSizeBytes`); continuing with DLQ-only settlement |
| `6003` | `FaultOfFaultSuppressed` | `Debug` | Suppressed `Fault<Fault<T>>` emission for a faulted fault message |
| `6004` | `ObserverCallbackFaulted` | `Warning` | Lifecycle observer callback threw an isolated exception |

## Message Scheduling & Cancellation (`IMessageScheduler`)

- **DI Lifetimes:** `IMessageScheduler` is registered **Scoped** (matching `IPublishEndpoint` and `ISendEndpointProvider`). Inside `IConsumer<T>`, prefer `context.ScheduleSendAsync` / `context.SchedulePublishAsync` / `context.CancelScheduledAsync` (the scoped `IMessageScheduler` also delegates automatically to the active `ConsumeContext`). From singleton services (e.g., `BackgroundService`), call `IBus.Schedule*` / `IBus.CancelScheduledAsync` directly.
- **Transparent `SendContext.ScheduledEnqueueTime` Routing:** Setting `ctx.ScheduledEnqueueTime` to a future timestamp on `SendAsync`, `PublishAsync`, `SendBatchAsync`, or `PublishBatchAsync` transparently routes those messages through durable scheduling; `null` or `<= nowUtc` preserves immediate delivery. Global `ISendFilter` / `IPublishFilter` pipelines execute first, and short-circuiting prevents scheduling (`IMessageScheduler` throws `InvalidOperationException` if a filter suppresses terminal execution).
- **Atomic Consume-and-Schedule:** Inside `IConsumer<T>`, scheduled messages propagate ambient `CorrelationId`, `CausationId`, and `ConversationId`, return a `ScheduledMessageHandle` with a client-generated UUIDv7 `TokenId`, and buffer in `AtomicOutgoingBuffer` -> `DeliveryAck.downstream_schedules` (or capture into the active `IBrokerOutgoingSink` when `UseEntityFrameworkInbox<TDbContext>()` is enabled). On consumer failure, buffered schedules are discarded cleanly with zero timers created.
- **Same-Attempt vs Cross-Transaction Cancellation:** Calling `context.CancelScheduledAsync(handle.TokenId)` inside the same consumer attempt removes the uncommitted entry locally and returns `true` without an RPC; unknown/earlier tokens fall through to broker cancellation via `IScopedClientDispatcher.CancelScheduledAsync`.
- **Bounds, Past/Zero Delays & TTL:**
  - `scheduledEnqueueTime` is always normalized to UTC.
  - Delays exceeding `MaxScheduleDelay` (`TimeSpan.FromSeconds(int.MaxValue)`, ~68 years) throw `ArgumentOutOfRangeException`.
  - Past or zero delays (`scheduledUtc <= nowUtc` or `delay <= TimeSpan.Zero`) dispatch immediately via the normal send/publish path and return a `ScheduledMessageHandle` whose `CancelScheduledAsync(handle.TokenId)` returns `false`.
  - When `SendContext.TimeToLive` is combined with a future `ScheduledEnqueueTime`, `MessageEnvelope.ExpiresAt` is computed as `scheduledUtc + TimeToLive` so messages do not expire while waiting to enqueue.

## Recurring CRON Scheduling (`IRecurringMessageScheduler`)

- **Singleton DI Lifetime:** `AddServiceBrokerClient(...)` automatically registers `IRecurringMessageScheduler` as a **`Singleton`** (separate from `IBus`), safe to inject into `BackgroundService`, controllers, or minimal APIs.
- **Startup Declarations (`AddRecurringSend<T>` / `AddRecurringPublish<T>`):** Validate `ScheduleKey`, `CronExpression`, `TimeZoneId`, `TimeToLive`, and duplicate keys fail-fast at configuration build time, then execute idempotent upserts during `ServiceBrokerClientHostedService.StartAsync` (including 0-endpoint producer-only hosts, logging **`EventId 9001`** `RecurringSchedulesDeclaredOnStartup`).

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://broker.internal:5001"));

    cfg.AddRecurringSend(
        scheduleKey: "orders:nightly-reconcile",
        endpointName: "orders",
        cronExpression: "0 2 * * *",
        message: new ReconcileOrders("all"),
        configure: opt =>
        {
            opt.TimeZoneId = "America/New_York";
            opt.MisfirePolicy = RecurringMisfirePolicy.FireOnceIfMissed;
            opt.TimeToLive = TimeSpan.FromHours(1);
        });

    cfg.AddRecurringPublish(
        scheduleKey: "metrics.heartbeat",
        cronExpression: "@hourly",
        message: new HeartbeatTick("client"));
});
```

- **Runtime Lifecycle Methods (`IRecurringMessageScheduler`):**
  - `UpsertRecurringSendAsync<TMessage>(scheduleKey, endpointName, cronExpression, message, configure?, ct)`
  - `UpsertRecurringPublishAsync<TMessage>(scheduleKey, cronExpression, message, configure?, ct)`
  - `PauseRecurringAsync(scheduleKey, ct)` — stops future firings while keeping the schedule definition (upserts preserve `IsPaused = 1`)
  - `ResumeRecurringAsync(scheduleKey, ct)` — computes the next future occurrence and arms a fresh timer
  - `TriggerRecurringNowAsync(scheduleKey, ct)` — dispatches one immediate instance (works even while paused) without disturbing `NextFireTimeUtc` or pause state
  - `DeleteRecurringAsync(scheduleKey, ct)` — deletes the schedule and stops any active timer dialog

> gRPC schedules carry `RecurringScheduleOrigin.Grpc`; targeting an existing `Manual` schedule created via the WebUI/Management API fails with `StatusCode.FailedPrecondition`. When gRPC ACLs are enabled, `UpsertRecurringSchedule` requires both `AllowManageRecurringSchedules` (matching `ScheduleKey`) and `AllowScheduleSend` / `AllowSchedulePublish`. See the [Developer Guide](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/developer-guide.md#recurring-cron-scheduling-irecurringmessagescheduler) for full CRON/DST/misfire details.

### Structured Log Event ID (`9001`)

| EventId | Name | Level | Meaning |
| :---: | :--- | :--- | :--- |
| `9001` | `RecurringSchedulesDeclaredOnStartup` | `Information` | Client host idempotently declared configured startup recurring CRON schedules during `StartAsync` |

## Client Authentication & mTLS

Configure outgoing gRPC authentication directly on `ServiceBrokerClientOptions` or via DI. Credentials are applied per call via gRPC `CallCredentials.FromInterceptor` with header keys normalized to lowercase.

```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("https://broker.internal:5001");

        // Choose one credential mechanism (or register via DI below):
        opt.UseApiKey(apiKey);                                               // x-sb-api-key header
        // opt.UseBearerTokenProvider(ct => tokenService.GetAccessToken(ct)); // live per-call JWT rotation
        // opt.UseCredentialsProvider(customProvider);                       // custom IClientCredentialsProvider
        // opt.UseClientCertificate(clientCert);                             // mTLS (caller-owned cert)
    });

    // Optional DI-managed Singleton registration (takes precedence over opt.CredentialsProvider):
    // cfg.UseCredentialsProvider<MyCustomCredentialsProvider>();
});
```

- **`UseApiKey(string apiKey)`:** Sends the static key in the `x-sb-api-key` metadata header on every outgoing gRPC call.
- **`UseBearerTokenProvider(Func<CancellationToken, ValueTask<string>>)`:** Invoked on every outgoing gRPC call to attach a raw or `Bearer `-prefixed token in the `authorization` header, enabling **live token rotation without recreating `GrpcChannel`**.
- **`UseCredentialsProvider(IClientCredentialsProvider)`:** Uses a caller-supplied provider instance to populate per-call metadata headers.
- **`IServiceBrokerClientConfigurator.UseCredentialsProvider<TProvider>()`:** Registers a DI-managed `IClientCredentialsProvider` as **`Singleton`**; when registered, it takes precedence over `ServiceBrokerClientOptions.CredentialsProvider`.
- **`UseClientCertificate(X509Certificate2)`:** Attaches a TLS client certificate containing a private key for mutual TLS over `https://`. **Caller retains ownership** of the certificate instance—`GrpcBrokerTransport` does **not** dispose it.
- **`AllowInsecureCredentials` (default `false`):** Configuring credentials against an `http://` `ServiceAddress` fails fast with `ServiceBrokerConfigurationException` unless `AllowInsecureCredentials = true` is explicitly set (which enables `UnsafeUseInsecureChannelCallCredentials` and emits a startup `Warning`). Always use `https://` in production.
- **`ConfigureGrpcChannel` precedence rules:**
  - Custom `GrpcChannelOptions.Credentials` set in `ConfigureGrpcChannel` remain intact.
  - Custom `SocketsHttpHandler` receives `ClientCertificate` (if not already present in `SslOptions.ClientCertificates`).
  - Non-`SocketsHttpHandler` `HttpHandler` implementations and custom `HttpClient` instances are left untouched (neither `ClientCertificate` nor default keep-alive settings are applied automatically).
  - When both `HttpHandler` and `HttpClient` remain `null`, a default `SocketsHttpHandler` is built with `ClientCertificate` (when configured) and `GrpcKeepAlivePingDelay` / `GrpcKeepAlivePingTimeout`.
- **Exception mapping & `ConsumeStreamWorker` backoff:**
  - gRPC `StatusCode.Unauthenticated` maps to `BrokerAuthenticationException` and `StatusCode.PermissionDenied` maps to `BrokerAuthorizationException` (with secret-scrubbed details) across unary RPCs and `ConsumeStream`.
  - On `ConsumeStream` failure, `ConsumeStreamWorker` logs an `Error` (with secrets redacted) and keeps the host running: `BrokerAuthenticationException` uses **normal exponential backoff** (allowing automatic recovery after token rotation/refresh), while `BrokerAuthorizationException` caps reconnect backoff at `ReconnectMaxDelay` to prevent tight retry storms.

## Documentation & Resources

- **Sagas & State Machines:** Add strongly typed state machines via [`ServiceBroker.Net.Sagas`](https://www.nuget.org/packages/ServiceBroker.Net.Sagas) *(built on the additive `IServiceBrokerClientServiceConfigurator.AddConsumer(Type, IConsumerDefinition?)`, `IReceiveEndpointConfigurator.ConfigureConsumer(Type)`, and `IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()` extensibility seams)*.
- **Transactional Outbox & Consumer Inbox:** Add `cfg.AddEntityFrameworkOutbox<TDbContext>(...)` and `ep.UseEntityFrameworkInbox<TDbContext>()` (or global `cfg.UseEntityFrameworkInbox<TDbContext>()`) to eliminate dual-writes and deduplicate deliveries in your application's own database. See [`ServiceBroker.Net.EntityFrameworkCore`](https://www.nuget.org/packages/ServiceBroker.Net.EntityFrameworkCore) and [`ServiceBroker.Net.Outbox.Abstractions`](https://www.nuget.org/packages/ServiceBroker.Net.Outbox.Abstractions).
- **Testing Harness Package:** [`ServiceBroker.Net.Testing`](https://www.nuget.org/packages/ServiceBroker.Net.Testing)
- **Repository & Broker Service Setup:** [github.com/Monarch73/ServiceBroker.NET](https://github.com/Monarch73/ServiceBroker.NET)
- **Technical Specification & ADRs:** [docs/spec](https://github.com/Monarch73/ServiceBroker.NET/tree/main/docs/spec)
- **DBA & Operations Runbook:** [docs/operations-runbook.md](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/operations-runbook.md)
- **License:** [MIT](https://github.com/Monarch73/ServiceBroker.NET/blob/main/LICENSE)
