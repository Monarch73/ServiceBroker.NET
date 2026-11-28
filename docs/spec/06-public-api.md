# 06 - Public API Specification

**Document ID:** `SPEC-06`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Complete public programming model, interfaces, generic constraints, DI lifetimes, configuration fluent DSL, and idiomatic C# 14 / .NET 10 usage examples.

---

## 1. API Design Philosophy

- **Familiar to MassTransit Developers:** Core concepts (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `ISendEndpointProvider`, `IConsumer<T>`, `ConsumeContext<T>`, `IRequestClient<T>`, `AddServiceBroker(...)`) follow intuitive naming and ergonomics.
- **Honest to SQL Server Service Broker:** Rather than pretending endpoints are RabbitMQ exchanges/queues, APIs expose Service Broker strengths cleanly—especially **first-class `SqlConnection`/`SqlTransaction` enlistment**, **`PartitionKey` conversation-group affinity**, **endpoint names mapped to Service Broker services**, and **provisioning modes**.
- **Async-First & Cancellation-Aware:** All I/O methods return `Task` or `ValueTask`, accept `CancellationToken cancellationToken = default`, and follow .NET naming conventions.

---

## 2. Core Public Interfaces (`ServiceBroker.Net.Abstractions`)

### 2.1 Publishing & Sending

```csharp
namespace ServiceBroker.Net;

/// <summary>
/// Publishes domain events to all subscribed Service Broker receive endpoints.
/// </summary>
public interface IPublishEndpoint
{
    Task PublishAsync<TMessage>(
        TMessage message,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    Task PublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>> configure,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}

/// <summary>
/// Sends commands point-to-point to a specific Service Broker receive endpoint.
/// </summary>
public interface ISendEndpoint
{
    string EndpointName { get; }

    Task SendAsync<TMessage>(
        TMessage message,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    Task SendAsync<TMessage>(
        TMessage message,
        Action<SendContext<TMessage>> configure,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}

/// <summary>
/// Resolves named send endpoints for point-to-point messaging.
/// </summary>
public interface ISendEndpointProvider
{
    ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Root messaging bus combining publishing, point-to-point sending, and request clients.
/// </summary>
public interface IBus : IPublishEndpoint, ISendEndpointProvider
{
    IRequestClient<TRequest> CreateRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null)
        where TRequest : class;
}
```

### 2.2 Transactional Enlistment (Application Transactions)

```csharp
namespace ServiceBroker.Net;

/// <summary>
/// Creates a messaging scope bound directly to an active SQL Server transaction,
/// ensuring domain database writes and Service Broker SENDs commit atomically.
/// </summary>
public interface ITransactionalBus
{
    /// <summary>
    /// Binds send/publish operations to the specified open SqlConnection and SqlTransaction.
    /// Does NOT commit, rollback, or dispose the caller's connection or transaction.
    /// </summary>
    ITransactionalBusScope UseTransaction(DbConnection connection, DbTransaction transaction);
}

public interface ITransactionalBusScope : IPublishEndpoint, ISendEndpointProvider
{
}
```

### 2.3 Consumers & Consume Context

```csharp
namespace ServiceBroker.Net;

public interface IConsumer<in TMessage>
    where TMessage : class
{
    Task ConsumeAsync(ConsumeContext<TMessage> context);
}

public interface ConsumeContext : IPublishEndpoint, ISendEndpointProvider
{
    Guid MessageId { get; }
    string MessageType { get; }
    Guid? CorrelationId { get; }
    Guid? CausationId { get; }
    Guid? ConversationId { get; }
    DateTimeOffset SentAt { get; }
    DateTimeOffset? ExpiresAt { get; }
    string SourceService { get; }
    string DestinationService { get; }
    IReadOnlyDictionary<string, string> Headers { get; }
    CancellationToken CancellationToken { get; }

    /// <summary>
    /// Native SQL Server Service Broker metadata for the received message.
    /// </summary>
    ServiceBrokerReceiveInfo BrokerInfo { get; }

    /// <summary>
    /// Exposes the active SQL Server connection and transaction owning this RECEIVE.
    /// Consumers MAY execute domain SQL commands on this transaction so business state
    /// changes commit/rollback atomically with message consumption.
    /// </summary>
    IServiceBrokerDatabaseContext Database { get; }

    /// <summary>
    /// Sends a response on the current request conversation dialog.
    /// Throws InvalidOperationException if the message is not a request expecting a reply.
    /// </summary>
    Task RespondAsync<TResponse>(
        TResponse response,
        CancellationToken cancellationToken = default)
        where TResponse : class;
}

public interface ConsumeContext<out TMessage> : ConsumeContext
    where TMessage : class
{
    TMessage Message { get; }
}

public sealed record ServiceBrokerReceiveInfo(
    Guid ConversationGroupId,
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string ServiceName,
    string ContractName,
    int RetryAttempt,
    int RedeliveryAttempt);

public interface IServiceBrokerDatabaseContext
{
    DbConnection Connection { get; }
    DbTransaction Transaction { get; }
}
```

> **Note on `ConsumeContext` Downstream Messaging:** Calling `context.PublishAsync(...)` or `(await context.GetSendEndpointAsync(...)).SendAsync(...)` inside a consumer **automatically enlists** in `context.Database.Transaction` and **automatically propagates** `CorrelationId`, `CausationId = context.MessageId`, and W3C `traceparent`!

### 2.4 Request / Response

```csharp
namespace ServiceBroker.Net;

public interface IRequestClient<in TRequest>
    where TRequest : class
{
    Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class;

    Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class;
}

public sealed class Response<T> where T : class
{
    public T Message { get; }
    public Guid MessageId { get; }
    public Guid? CorrelationId { get; }
    public IReadOnlyDictionary<string, string> Headers { get; }
}

public sealed class Response<T1, T2>
    where T1 : class
    where T2 : class
{
    public bool Is<T>([NotNullWhen(true)] out Response<T>? result) where T : class;
}
```

### 2.5 Send / Publish Contexts & Filters

```csharp
namespace ServiceBroker.Net;

public class SendContext
{
    public Guid MessageId { get; set; }
    public Guid? CorrelationId { get; set; }
    public Guid? CausationId { get; set; }
    public TimeSpan? TimeToLive { get; set; }
    public string? PartitionKey { get; set; }
    public IDictionary<string, string> Headers { get; }
}

public sealed class SendContext<TMessage> : SendContext where TMessage : class
{
    public TMessage Message { get; }
}

public sealed class PublishContext<TMessage> : SendContext where TMessage : class
{
    public TMessage Message { get; }
}

public interface IConsumeFilter
{
    Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, Task> next);
}

public interface ISendFilter
{
    Task InvokeAsync(SendContext context, Func<SendContext, Task> next);
}

public interface IPublishFilter
{
    Task InvokeAsync(SendContext context, Func<SendContext, Task> next);
}
```

### 2.6 Serialization & Versioning Extensibility

```csharp
namespace ServiceBroker.Net;

[AttributeUsage(AttributeTargets.Class | AttributeTargets.Interface, Inherited = false)]
public sealed class MessageTypeAttribute : Attribute
{
    public MessageTypeAttribute(string urn) { ... }
    public MessageTypeAttribute(string @namespace, string name) { ... }
    public int Version { get; init; } = 1;
}

public interface IMessageSerializer
{
    string ContentType { get; }
    ReadOnlyMemory<byte> SerializeEnvelope(MessageEnvelope envelope);
    MessageEnvelope DeserializeEnvelope(ReadOnlyMemory<byte> body);
    object DeserializePayload(JsonElement payload, Type targetType);
    JsonElement SerializePayload(object message, Type messageType);
}

public interface IMessageUpcaster
{
    string SourceMessageType { get; }
    string TargetMessageType { get; }
    JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers);
}
```

---

## 3. Dependency Injection Lifetimes

| Service Interface | DI Lifetime | Notes |
| :--- | :--- | :--- |
| `IBus` | **Singleton** | Thread-safe; uses pooled SQL connections on demand. |
| `ISendEndpointProvider` | **Scoped** (resolves to `ConsumeContext` when inside a consumer scope, or `IBus` outside) | Ensures downstream sends inside a consumer automatically enlist in the active receive transaction! |
| `IPublishEndpoint` | **Scoped** (same ambient-scope behavior as `ISendEndpointProvider`) | Prevents accidental non-transactional publishes when injected into services called by consumers. |
| `ITransactionalBus` | **Singleton** | Stateless factory creating lightweight `ITransactionalBusScope` structs/objects. |
| `IRequestClient<TRequest>` | **Scoped** | Propagates ambient `CorrelationId`/trace context when resolved inside HTTP or consumer scopes. |
| `IConsumer<TMessage>` | **Scoped** | Fresh `AsyncServiceScope` created per consumed message. |
| `IConsumeFilter` / `ISendFilter` / `IPublishFilter` | **Scoped** (or Singleton if explicitly registered) | Resolved from message scope so filters can depend on scoped services. |
| `IMessageSerializer` | **Singleton** | Thread-safe `System.Text.Json` serializer. |

---

## 4. Complete Usage Examples

### 4.1 Dependency Injection & Configuration (`Program.cs`)

```csharp
builder.Services.AddServiceBroker(cfg =>
{
    cfg.UseSqlServer(sql =>
    {
        sql.ConnectionString = builder.Configuration.GetConnectionString("DefaultConnection")!;
        sql.SchemaName = "sb";
        sql.ApplicationName = "orders-service";
        sql.ProvisioningMode = builder.Environment.IsDevelopment()
            ? ProvisioningMode.AutoCreate
            : ProvisioningMode.ValidateOnly;
        sql.DefaultDialogPoolSize = 16;
        sql.MaxDialogAge = TimeSpan.FromHours(1);
        sql.MaxMessagesPerDialog = 10_000;
    });

    // Global retry defaults
    cfg.UseImmediateRetry(r => r
        .Exponential(retryLimit: 3, minInterval: TimeSpan.FromMilliseconds(100), maxInterval: TimeSpan.FromSeconds(2))
        .Ignore<ValidationException>());

    cfg.UseDelayedRedelivery(r => r
        .Intervals(TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5)));

    // Register consumers & request clients
    cfg.AddConsumer<OrderSubmittedConsumer>();
    cfg.AddConsumer<CheckInventoryConsumer>();
    cfg.AddRequestClient<CheckInventoryRequest>("inventory", timeout: TimeSpan.FromSeconds(15));

    // Configure receive endpoints explicitly (or call cfg.ConfigureEndpoints())
    cfg.ReceiveEndpoint("orders", e =>
    {
        e.ConcurrencyLimit = 8;
        e.ReceiveBatchSize = 1;
        e.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
        e.ConfigureConsumer<OrderSubmittedConsumer>();
    });

    cfg.ReceiveEndpoint("inventory", e =>
    {
        e.ConcurrencyLimit = 4;
        e.ConfigureConsumer<CheckInventoryConsumer>();
    });
});

// Health Checks (Phase 10)
builder.Services.AddHealthChecks()
    .AddServiceBrokerHealthCheck(name: "sql-service-broker");
```

### 4.2 Message Contracts

```csharp
[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(
    Guid OrderId,
    string CustomerId,
    decimal TotalAmount);

[MessageType("urn:message:inventory:check-inventory:v1")]
public sealed record CheckInventoryRequest(string Sku, int Quantity);

[MessageType("urn:message:inventory:inventory-available:v1")]
public sealed record InventoryAvailable(string Sku, int ReservedQuantity);

[MessageType("urn:message:inventory:inventory-insufficient:v1")]
public sealed record InventoryInsufficient(string Sku, int AvailableQuantity);
```

### 4.3 Publishing Events & Point-to-Point Sending

```csharp
// Publish to all subscribed endpoints (native multicast SEND)
await publishEndpoint.PublishAsync(
    new OrderSubmitted(order.Id, order.CustomerId, order.Total),
    ctx =>
    {
        ctx.PartitionKey = order.CustomerId; // FIFO ordering per customer
        ctx.Headers["x-tenant-id"] = tenantId;
    },
    cancellationToken);

// Point-to-point Send to a specific endpoint
var endpoint = await sendEndpointProvider.GetSendEndpointAsync("billing", cancellationToken);
await endpoint.SendAsync(new ChargeCustomer(order.Id, order.Total), cancellationToken);
```

### 4.4 Atomic Application Transaction Integration (Zero Outbox!)

```csharp
await using var connection = new SqlConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken);

// 1. Insert domain row
await using var cmd = new SqlCommand(
    "INSERT INTO dbo.Orders (Id, CustomerId, Total) VALUES (@Id, @CustomerId, @Total)",
    connection,
    transaction);
cmd.Parameters.AddWithValue("@Id", order.Id);
cmd.Parameters.AddWithValue("@CustomerId", order.CustomerId);
cmd.Parameters.AddWithValue("@Total", order.Total);
await cmd.ExecuteNonQueryAsync(cancellationToken);

// 2. Publish Service Broker message in the EXACT SAME SQL transaction
var txBus = transactionalBus.UseTransaction(connection, transaction);
await txBus.PublishAsync(new OrderSubmitted(order.Id, order.CustomerId, order.Total), cancellationToken);

// 3. Single atomic commit: either BOTH the row and message exist, or NEITHER does!
await transaction.CommitAsync(cancellationToken);
```

### 4.5 Strongly Typed Consumer Using Active Receive Transaction

```csharp
public sealed class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger)
    : IConsumer<OrderSubmitted>
{
    public async Task ConsumeAsync(ConsumeContext<OrderSubmitted> context)
    {
        var order = context.Message;
        logger.LogInformation("Processing order {OrderId}", order.OrderId);

        // Execute domain SQL in the SAME transaction as RECEIVE
        await using var cmd = context.Database.Connection.CreateCommand();
        cmd.Transaction = context.Database.Transaction;
        cmd.CommandText = "UPDATE dbo.Orders SET Status = 'Processing' WHERE Id = @Id";
        var p = cmd.CreateParameter();
        p.ParameterName = "@Id";
        p.Value = order.OrderId;
        cmd.Parameters.Add(p);
        await cmd.ExecuteNonQueryAsync(context.CancellationToken);

        // Downstream publish automatically enlists in context.Database.Transaction
        // and propagates CorrelationId + CausationId
        await context.PublishAsync(
            new OrderProcessingStarted(order.OrderId),
            context.CancellationToken);
    }
}
```

### 4.6 Request / Response (Multi-Response)

```csharp
// Consumer
public sealed class CheckInventoryConsumer(IInventoryStore store)
    : IConsumer<CheckInventoryRequest>
{
    public async Task ConsumeAsync(ConsumeContext<CheckInventoryRequest> context)
    {
        var available = await store.GetAvailableAsync(context.Message.Sku, context.CancellationToken);
        if (available >= context.Message.Quantity)
        {
            await context.RespondAsync(new InventoryAvailable(context.Message.Sku, context.Message.Quantity));
        }
        else
        {
            await context.RespondAsync(new InventoryInsufficient(context.Message.Sku, available));
        }
    }
}

// Caller
var response = await requestClient.GetResponseAsync<InventoryAvailable, InventoryInsufficient>(
    new CheckInventoryRequest("SKU-100", 5),
    cancellationToken);

if (response.Is<InventoryAvailable>(out var ok))
{
    Console.WriteLine($"Reserved {ok.Message.ReservedQuantity}");
}
else if (response.Is<InventoryInsufficient>(out var insufficient))
{
    Console.WriteLine($"Only {insufficient.Message.AvailableQuantity} left");
}
```

---

## 5. Exception Hierarchy

```text
ServiceBrokerException (abstract base)
├── ServiceBrokerConfigurationException    (invalid options, duplicate endpoints/URNs)
├── ServiceBrokerNotEnabledException       (is_broker_enabled = 0)
├── ServiceBrokerUnsupportedEngineException(Azure SQL Single DB, etc.)
├── TopologyValidationException            (missing objects in ValidateOnly mode)
├── IncompatibleSchemaVersionException     (DB schema newer than library)
├── MessageTooLargeException               (exceeds MaxMessageSizeBytes)
├── MessageSerializationException          (JSON serialization/deserialization error)
├── QueueDisabledException                 (SQL Server disabled queue, error 9617)
├── RequestTimeoutException                (Request/Response timed out)
└── RequestFaultException                  (Remote consumer faulted a request)
```
