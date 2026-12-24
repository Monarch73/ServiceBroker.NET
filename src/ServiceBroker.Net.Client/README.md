# ServiceBroker.Net.Client

Zero-SQL **gRPC HTTP/2 Client SDK** for [**ServiceBroker.NET**](https://github.com/Monarch73/ServiceBroker.NET)—a `.NET 10` MassTransit-inspired durable messaging broker powered natively by **Microsoft SQL Server Service Broker**.

Application services referencing `ServiceBroker.Net.Client` hold **zero SQL Server credentials**, **zero `Microsoft.Data.SqlClient` dependencies**, and communicate exclusively over HTTP/2 gRPC with a running [`ServiceBroker.Net.Service`](https://github.com/Monarch73/ServiceBroker.NET#devops-quickstart-running-servicebrokernetservice) container.

## Key Features

- **Zero SQL Credentials in Apps:** Only `ServiceBroker.Net.Service` talks to SQL Server; clients connect over gRPC (port `5001`).
- **Familiar Ergonomics:** `IBus`, `IMessageScheduler`, `ISendEndpointProvider`, `IPublishEndpoint`, `IRequestClient<TRequest>`, and `IConsumer<TMessage>` with scoped DI lifetimes.
- **Native Message Scheduling & Cancellation:** Schedule commands/events via `IMessageScheduler`, `IBus`, `ConsumeContext`, or `SendContext.ScheduledEnqueueTime`. Backed by native SQL Server `BEGIN CONVERSATION TIMER` on the broker with zero table polling, atomic consume-and-schedule via `DeliveryAck.downstream_schedules`, and deadlock-free cancellation.
- **Strict Ordering & Parallelism:** Optional `PartitionKey` guarantees FIFO delivery per entity (via SQL conversation groups) while scaling horizontally across keys.
- **Atomic Consume-and-Forward:** `context.SendAsync` / `context.PublishAsync` called inside a consumer commit atomically in the exact same SQL `RECEIVE` transaction on `ACK`—and discard cleanly on retry or failure.
- **Four-Tier Reliability:** Fast in-process immediate retries (`UseImmediateRetry`), durable SQL `DialogTimer` delayed redelivery (`UseDelayedRedelivery`), automatic poison-message quarantine, and native Dead-Letter Queues (DLQs).
- **Observability & Health Built In:** W3C OpenTelemetry trace propagation (`ServiceBroker.Net`), `System.Diagnostics.Metrics` counters/histograms, and ASP.NET Core `AddServiceBrokerClientHealthCheck()`.

## Installation

```bash
dotnet add package ServiceBroker.Net.Client
```

> `ServiceBroker.Net.Abstractions` is automatically installed as a transitive dependency. For shared DTO/contract-only projects (e.g., `MyCompany.Contracts.csproj`), install **`ServiceBroker.Net.Abstractions`** directly so contract libraries remain free of gRPC/Protobuf dependencies.

### Prerequisites

- **`.NET 10`** (`net10.0`)
- A running [**`ServiceBroker.Net.Service`**](https://github.com/Monarch73/ServiceBroker.NET#devops-quickstart-running-servicebrokernetservice) broker connected to SQL Server 2019 / 2022 / 2025 or Azure SQL Managed Instance.

### Namespace Quick Reference

| Package | Namespace | Purpose |
| :--- | :--- | :--- |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client` | `AddServiceBrokerClient(...)` DI extensions, client runtime & `IServiceBrokerHostedService` marker |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Configuration` | Client options, retry/redelivery, receive endpoint configurators & `IServiceBrokerClientServiceConfigurator` |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Health` | Health check integration for broker gRPC connectivity |
| `ServiceBroker.Net.Client` | `ServiceBroker.Net.Client.Extensibility` | Additive provider seams (`IBrokerOutgoingSink` with `TryRemoveScheduled`, `IBrokerConsumeOutgoingScope`, `IBrokerEnvelopePreparer` with `PrepareScheduleSendAsync` / `PrepareSchedulePublishAsync`, `IRawBrokerTransportDispatcher` with `ScheduleRawAsync`, `PreparedOutgoingEnvelope` with `ScheduleTokenId` & `ScheduledEnqueueTimeUtc`, `BrokerOutgoingOperationKind`) |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Messaging` | `IBus`, `IMessageScheduler`, `ScheduledMessageHandle`, `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>` |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Protocol` | `MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`, `SendContext.ScheduledEnqueueTime`, `ServiceBrokerHeaders`, `[MessageType]` |
| `ServiceBroker.Net.Abstractions` | `ServiceBroker.Net.Exceptions` | `RequestTimeoutException`, `RequestFaultException`, `MessageSerializationException`, `ServiceBrokerException` |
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

- **Transactional Outbox & Consumer Inbox:** Add `cfg.AddEntityFrameworkOutbox<TDbContext>(...)` and `ep.UseEntityFrameworkInbox<TDbContext>()` (or global `cfg.UseEntityFrameworkInbox<TDbContext>()`) to eliminate dual-writes and deduplicate deliveries in your application's own database. See [`ServiceBroker.Net.EntityFrameworkCore`](../ServiceBroker.Net.EntityFrameworkCore/README.md) and [`ServiceBroker.Net.Outbox.Abstractions`](../ServiceBroker.Net.Outbox.Abstractions/README.md) *(upcoming NuGet packages; use project references until published)*.
- **Testing Harness Package:** [`ServiceBroker.Net.Testing`](https://www.nuget.org/packages/ServiceBroker.Net.Testing)
- **Repository & Broker Service Setup:** [github.com/Monarch73/ServiceBroker.NET](https://github.com/Monarch73/ServiceBroker.NET)
- **Technical Specification & ADRs:** [docs/spec](https://github.com/Monarch73/ServiceBroker.NET/tree/main/docs/spec)
- **DBA & Operations Runbook:** [docs/operations-runbook.md](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/operations-runbook.md)
- **License:** [MIT](https://github.com/Monarch73/ServiceBroker.NET/blob/main/LICENSE)
