# 06 - Public API & Service Interface Specification

**Document ID:** `SPEC-06`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Complete public programming model across `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service` (Configuration & Management REST/OpenAPI API), and `ServiceBroker.Net.TestBench` (REST + Streamable HTTP MCP), including DI lifetimes, fluent configuration DSL, exception hierarchy, and idiomatic `.NET 11` examples.

---

## 1. API Design Philosophy & Dependency Boundaries

- **Familiar to MassTransit Developers:** Core client concepts (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `ISendEndpointProvider`, `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `AddServiceBrokerClient`) preserve clean, intuitive ergonomics.
- **Zero SQL Coupling in Clients (`ADR-011`):** `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` have **zero** dependency on `Microsoft.Data.SqlClient`. Client applications never configure SQL connection strings or SQL transactions; instead, downstream sends/publishes/responses inside `IConsumer<T>` automatically commit atomically with the broker's SQL `RECEIVE` transaction upon `ACK` (`FR-047`), and standalone `SendBatchAsync` / `PublishBatchAsync` commit atomically on the broker.
- **.NET 11 & C# 15 Idioms:**
  - `#nullable enable` across every public signature and type.
  - Primary constructors, `sealed record` types, `init` / `required` properties, `Guid.CreateVersion7()`, `TimeProvider`, `IReadOnlyDictionary<string, string>`, `ReadOnlyMemory<byte>`, and `params ReadOnlySpan<T>` overloads where appropriate.
  - Explicit `CancellationToken cancellationToken = default` parameter on **every** asynchronous method (`Task` and `ValueTask`).
- **Strict Dependency Boundaries:**
  - `ServiceBroker.Net.Abstractions`: .NET 11 BCL + `System.Text.Json` only.
  - `ServiceBroker.Net.Client`: `Abstractions` + `Grpc.Net.Client` + `Microsoft.Extensions.*` abstractions.
  - `ServiceBroker.Net.Service`: `Abstractions` + `Microsoft.Data.SqlClient` + `Grpc.AspNetCore` + ASP.NET Core / `Microsoft.AspNetCore.OpenApi`.

> **v2.0 Supersession Note (`ADR-011`):** `ITransactionalBus`, `ITransactionalBusScope`, and `ConsumeContext.Database` (`IServiceBrokerDatabaseContext`) from the v1.0 draft (`FR-033`–`FR-035`) are **superseded** and removed from the public API.

---

## 2. Core Public Messaging Contracts (`ServiceBroker.Net.Abstractions`)

### 2.1 Publishing & Point-to-Point Sending

```csharp
#nullable enable

namespace ServiceBroker.Net;

/// <summary>
/// Publishes domain events to all subscribed Service Broker receive endpoints via ServiceBroker.Net.Service.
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

    /// <summary>
    /// Atomically publishes a batch of events inside a single SQL Server Service Broker transaction on the broker service (FR-047).
    /// </summary>
    Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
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

    /// <summary>
    /// Atomically sends a batch of commands to this endpoint inside a single SQL Server transaction on the broker service (FR-047).
    /// </summary>
    Task SendBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<SendContext<TMessage>>? configureEach = null,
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
/// Root messaging bus combining event publishing, point-to-point sending, and request/response clients.
/// </summary>
public interface IBus : IPublishEndpoint, ISendEndpointProvider
{
    IRequestClient<TRequest> CreateRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null)
        where TRequest : class;
}
```

### 2.2 Consumers & Consume Context

```csharp
#nullable enable

namespace ServiceBroker.Net;

/// <summary>
/// Processes incoming strongly typed messages of type <typeparamref name="TMessage"/>.
/// A fresh DI AsyncServiceScope is created per consumed message.
/// </summary>
public interface IConsumer<in TMessage>
    where TMessage : class
{
    Task ConsumeAsync(
        ConsumeContext<TMessage> context,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Untyped metadata and atomic downstream messaging entry point for a received Service Broker message.
/// </summary>
public interface ConsumeContext : IPublishEndpoint, ISendEndpointProvider
{
    Guid MessageId { get; }
    string MessageType { get; }
    IReadOnlyList<string> MessageTypes { get; }
    int SchemaVersion { get; }
    Guid? CorrelationId { get; }
    Guid? CausationId { get; }
    Guid? ConversationId { get; }
    DateTimeOffset SentAt { get; }
    DateTimeOffset? ExpiresAt { get; }
    string SourceService { get; }
    string DestinationService { get; }
    string? ResponseService { get; }
    IReadOnlyDictionary<string, string> Headers { get; }
    CancellationToken CancellationToken { get; }

    /// <summary>
    /// Native SQL Server Service Broker queue and dialog metadata forwarded by ServiceBroker.Net.Service.
    /// </summary>
    ServiceBrokerReceiveInfo BrokerInfo { get; }

    /// <summary>
    /// Buffers a response to be sent on the current request conversation dialog atomically on ACK.
    /// Throws <see cref="InvalidOperationException"/> if the incoming message is not a request expecting a reply.
    /// </summary>
    Task RespondAsync<TResponse>(
        TResponse response,
        CancellationToken cancellationToken = default)
        where TResponse : class;

    /// <summary>
    /// Buffers a response with custom send headers to be sent atomically on ACK.
    /// </summary>
    Task RespondAsync<TResponse>(
        TResponse response,
        Action<SendContext<TResponse>> configure,
        CancellationToken cancellationToken = default)
        where TResponse : class;
}

/// <summary>
/// Typed consume context exposing the deserialized <typeparamref name="TMessage"/> payload.
/// </summary>
public interface ConsumeContext<out TMessage> : ConsumeContext
    where TMessage : class
{
    TMessage Message { get; }
}

/// <summary>
/// Native SQL Server Service Broker queue and delivery metadata for a received message.
/// </summary>
public sealed record ServiceBrokerReceiveInfo(
    string DeliveryId,
    Guid ConversationGroupId,
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string ServiceName,
    string ContractName,
    int RetryAttempt,
    int RedeliveryAttempt,
    DateTimeOffset LeaseExpiresAt);
```

> **Atomic Consume-and-Forward & Context Propagation (`FR-047`):** Calling `context.PublishAsync`, `(await context.GetSendEndpointAsync("billing", cancellationToken)).SendAsync`, or `context.RespondAsync` inside a consumer **automatically buffers** the outgoing messages onto the consume scope (discarded if the consumer throws or retries!) and transmits them inside the gRPC `ACK` frame so `ServiceBroker.Net.Service` commits the incoming `RECEIVE` and all downstream `SEND`/`PUBLISH`/`RESPOND` statements in **one single ACID SQL Server transaction**—while automatically propagating `CorrelationId`, setting `CausationId = context.MessageId`, and forwarding W3C `traceparent` / `tracestate` headers.

### 2.3 Request / Response

```csharp
#nullable enable
using System.Diagnostics.CodeAnalysis;

namespace ServiceBroker.Net;

public interface IRequestClient<TRequest>
    where TRequest : class
{
    Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class;

    Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class;

    Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class;

    Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class;
}

public sealed class Response<TResponse>(
    TResponse message,
    Guid messageId,
    Guid? correlationId,
    IReadOnlyDictionary<string, string> headers)
    where TResponse : class
{
    public TResponse Message { get; } = message ?? throw new ArgumentNullException(nameof(message));
    public Guid MessageId { get; } = messageId;
    public Guid? CorrelationId { get; } = correlationId;
    public IReadOnlyDictionary<string, string> Headers { get; } = headers ?? throw new ArgumentNullException(nameof(headers));
}

public sealed class Response<T1, T2>
    where T1 : class
    where T2 : class
{
    private readonly Response<T1>? _first;
    private readonly Response<T2>? _second;

    public Response(Response<T1> first)
    {
        ArgumentNullException.ThrowIfNull(first);
        _first = first;
    }

    public Response(Response<T2> second)
    {
        ArgumentNullException.ThrowIfNull(second);
        _second = second;
    }

    public bool Is<T>([NotNullWhen(true)] out Response<T>? result)
        where T : class
    {
        if (typeof(T) == typeof(T1) && _first is Response<T> firstMatch)
        {
            result = firstMatch;
            return true;
        }

        if (typeof(T) == typeof(T2) && _second is Response<T> secondMatch)
        {
            result = secondMatch;
            return true;
        }

        result = null;
        return false;
    }
}
```

### 2.4 Send / Publish Contexts & Middleware Filters

```csharp
#nullable enable

namespace ServiceBroker.Net;

public class SendContext
{
    public Guid MessageId { get; set; } = Guid.CreateVersion7();
    public Guid? CorrelationId { get; set; }
    public Guid? CausationId { get; set; }
    public Guid? ConversationId { get; set; }
    public TimeSpan? TimeToLive { get; set; }
    public string? PartitionKey { get; set; }
    public IDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
}

public sealed class SendContext<TMessage>(TMessage message) : SendContext
    where TMessage : class
{
    public TMessage Message { get; } = message ?? throw new ArgumentNullException(nameof(message));
}

public sealed class PublishContext<TMessage>(TMessage message) : SendContext
    where TMessage : class
{
    public TMessage Message { get; } = message ?? throw new ArgumentNullException(nameof(message));
}

public interface IConsumeFilter
{
    Task InvokeAsync(
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}

public interface ISendFilter
{
    Task InvokeAsync(
        SendContext context,
        Func<SendContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}

public interface IPublishFilter
{
    Task InvokeAsync(
        SendContext context,
        Func<SendContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}
```

### 2.5 Wire Envelope, Serialization & Schema Versioning Contracts

```csharp
#nullable enable
using System.Text.Json;
using System.Text.Json.Nodes;

namespace ServiceBroker.Net;

[AttributeUsage(AttributeTargets.Class | AttributeTargets.Interface, Inherited = false, AllowMultiple = false)]
public sealed class MessageTypeAttribute : Attribute
{
    public MessageTypeAttribute(string urn)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(urn);
        Urn = urn;
    }

    public MessageTypeAttribute(string @namespace, string name, int version = 1)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentOutOfRangeException.ThrowIfLessThan(version, 1);

        Urn = $"urn:message:{@namespace}:{name}:v{version}";
        Version = version;
    }

    public string Urn { get; }
    public int Version { get; init; } = 1;
}

public sealed record MessageEnvelope
{
    public string EnvelopeVersion { get; init; } = "1.0";
    public required Guid MessageId { get; init; }
    public required string MessageType { get; init; }
    public IReadOnlyList<string> MessageTypes { get; init; } = [];
    public int SchemaVersion { get; init; } = 1;
    public Guid? CorrelationId { get; init; }
    public Guid? CausationId { get; init; }
    public Guid? ConversationId { get; init; }
    public required DateTimeOffset SentAt { get; init; }
    public DateTimeOffset? ExpiresAt { get; init; }
    public required string SourceService { get; init; }
    public string? DestinationService { get; init; }
    public string? ResponseService { get; init; }
    public string ContentType { get; init; } = "application/json; charset=utf-8";
    public IReadOnlyDictionary<string, string> Headers { get; init; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
    public required JsonElement Payload { get; init; }
}

public enum DeadLetterReason
{
    RetryExhausted = 1,
    NonRetryableException = 2,
    DeserializationFailed = 3,
    UnhandledMessageType = 4,
    MessageExpired = 5,
    PoisonMessageQuarantined = 6
}

public sealed record FaultMetadata(
    string ExceptionType,
    string Message,
    string? StackTrace,
    int RetryAttempts,
    int RedeliveryAttempts,
    string HostName);

public sealed record DeadLetterEnvelope(
    string DlqVersion,
    DateTimeOffset DeadLetteredAt,
    DeadLetterReason Reason,
    string OriginalEndpoint,
    string OriginalService,
    Guid OriginalConversationHandle,
    long OriginalMessageSequenceNumber,
    FaultMetadata Fault,
    MessageEnvelope? OriginalEnvelope,
    string? RawBodyBase64);

public interface IMessageTypeNameFormatter
{
    string FormatMessageType(Type messageType);
}

public interface IEndpointNameFormatter
{
    string FormatEndpointName(Type consumerType);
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

## 3. Client Configuration & Registration API (`ServiceBroker.Net.Client`)

### 3.1 Dependency Injection & Health Check Extensions

```csharp
#nullable enable
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace ServiceBroker.Net.Client;

public static class ServiceBrokerClientServiceCollectionExtensions
{
    /// <summary>
    /// Registers ServiceBroker.Net.Client gRPC transport, consumers, request clients, and hosted stream workers.
    /// </summary>
    public static IServiceCollection AddServiceBrokerClient(
        this IServiceCollection services,
        Action<IServiceBrokerClientConfigurator> configure);
}

public static class ServiceBrokerClientHealthCheckBuilderExtensions
{
    /// <summary>
    /// Adds an <see cref="IHealthCheck"/> reporting gRPC broker connectivity and active consume stream liveness.
    /// </summary>
    public static IHealthChecksBuilder AddServiceBrokerClientHealthCheck(
        this IHealthChecksBuilder builder,
        string name = "servicebroker-client",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null);
}
```

### 3.2 Fluent Client Configuration & Options

```csharp
#nullable enable
using System.Reflection;
using System.Text.Json;

namespace ServiceBroker.Net.Client;

public enum UnhandledMessagePolicy
{
    MoveToDeadLetter = 0,
    LogAndDiscard = 1,
    Discard = 2
}

public enum ExpiredMessagePolicy
{
    Discard = 0,
    MoveToDeadLetter = 1
}

public interface IServiceBrokerClientConfigurator
{
    IServiceBrokerClientConfigurator UseBrokerService(Action<ServiceBrokerClientOptions> configure);
    IServiceBrokerClientConfigurator ConfigureJsonOptions(Action<JsonSerializerOptions> configure);
    IServiceBrokerClientConfigurator UseMessageSerializer<TSerializer>() where TSerializer : class, IMessageSerializer;
    IServiceBrokerClientConfigurator UseEndpointNameFormatter<TFormatter>() where TFormatter : class, IEndpointNameFormatter;
    IServiceBrokerClientConfigurator UseMessageTypeNameFormatter<TFormatter>() where TFormatter : class, IMessageTypeNameFormatter;

    IServiceBrokerClientConfigurator AddMessageUpcaster<TUpcaster>() where TUpcaster : class, IMessageUpcaster;
    IServiceBrokerClientConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;
    IServiceBrokerClientConfigurator AddSendFilter<TFilter>() where TFilter : class, ISendFilter;
    IServiceBrokerClientConfigurator AddPublishFilter<TFilter>() where TFilter : class, IPublishFilter;

    IServiceBrokerClientConfigurator AddConsumer<TConsumer>() where TConsumer : class;
    IServiceBrokerClientConfigurator AddConsumers(params ReadOnlySpan<Assembly> assemblies);
    IServiceBrokerClientConfigurator AddRequestClient<TRequest>(string destinationEndpoint, TimeSpan? timeout = null)
        where TRequest : class;

    IServiceBrokerClientConfigurator ReceiveEndpoint(string endpointName, Action<IReceiveEndpointConfigurator> configure);
    IServiceBrokerClientConfigurator ConfigureEndpoints();

    IServiceBrokerClientConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);
    IServiceBrokerClientConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);
}

public interface IReceiveEndpointConfigurator
{
    int ConcurrencyLimit { get; set; }
    int ReceiveBatchSize { get; set; }
    TimeSpan ReceiveWaitTimeout { get; set; }
    /// <summary>Default false for endpoint queues; set true to enable SQL Server native POISON_MESSAGE_HANDLING.</summary>
    bool EnableNativePoisonMessageHandling { get; set; }
    int PoisonRollbackThreshold { get; set; }
    UnhandledMessagePolicy UnhandledMessagePolicy { get; set; }
    ExpiredMessagePolicy ExpiredMessagePolicy { get; set; }

    IReceiveEndpointConfigurator ConfigureConsumer<TConsumer>() where TConsumer : class;
    IReceiveEndpointConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);
    IReceiveEndpointConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);
    IReceiveEndpointConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;
}

public interface IRetryConfigurator
{
    IRetryConfigurator None();
    IRetryConfigurator Immediate(int retryLimit);
    IRetryConfigurator Interval(int retryLimit, TimeSpan interval);
    IRetryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals);
    IRetryConfigurator Exponential(
        int retryLimit,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        TimeSpan? delta = null,
        bool useJitter = true);

    IRetryConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
    IRetryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
}

public interface IDelayedRedeliveryConfigurator
{
    IDelayedRedeliveryConfigurator None();
    IDelayedRedeliveryConfigurator Intervals(params ReadOnlySpan<TimeSpan> intervals);
    IDelayedRedeliveryConfigurator Exponential(
        int retryLimit,
        TimeSpan minInterval,
        TimeSpan maxInterval,
        bool useJitter = true);

    IDelayedRedeliveryConfigurator Handle<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
    IDelayedRedeliveryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null) where TException : Exception;
}

public sealed class ServiceBrokerClientOptions
{
    public Uri ServiceAddress { get; set; } = new("http://localhost:5001");
    public string ApplicationName { get; set; } = string.Empty;
    public string ClientInstanceId { get; set; } = $"{Environment.MachineName}-{Guid.NewGuid():N}"[..Math.Min(48, Environment.MachineName.Length + 33)];
    public TimeSpan DefaultRequestTimeout { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan DeliveryLeaseHeartbeatInterval { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan ReconnectMinDelay { get; set; } = TimeSpan.FromMilliseconds(500);
    public TimeSpan ReconnectMaxDelay { get; set; } = TimeSpan.FromSeconds(30);
    public int MaxMessageSizeBytes { get; set; } = 4 * 1024 * 1024;
    public bool IncludeStackTraceInDeadLetters { get; set; }
    public bool IncludeExceptionDetailsInFaults { get; set; }
    public bool LogMessagePayloads { get; set; }
}
```

### 3.3 Client Dependency Injection Lifetimes

| Service Interface | DI Lifetime | Resolution & Behavior Notes |
| :--- | :--- | :--- |
| `IBus` | **Singleton** | Thread-safe root entry point backed by a shared multiplexed HTTP/2 `GrpcChannel`. |
| `ISendEndpointProvider` | **Scoped** | Resolves to the active `ConsumeContext` when inside a consumer `AsyncServiceScope` (so downstream sends buffer for atomic `ACK` commit!), or delegates to `IBus` outside a consumer scope. |
| `IPublishEndpoint` | **Scoped** | Same ambient-scope delegation as `ISendEndpointProvider`; ensures downstream publishes from helper services invoked by consumers commit atomically on `ACK`. |
| `IRequestClient<TRequest>` | **Scoped** | Automatically propagates ambient `CorrelationId` and W3C `Activity` trace context when resolved in HTTP or consumer scopes. |
| `IConsumer<TMessage>` | **Scoped** | Resolved from a fresh `AsyncServiceScope` created per delivered message and deterministically disposed via `DisposeAsync()`. |
| `IConsumeFilter` / `ISendFilter` / `IPublishFilter` | **Scoped** | Resolved inside the active scope so filters can inject scoped dependencies (`ILogger`, tenant context, etc.). |
| `IMessageSerializer` | **Singleton** | Thread-safe `System.Text.Json` serializer backed by cached `JsonSerializerOptions`. |
| `ServiceBrokerClientHostedService` | **Singleton (`IHostedService`)** | Coordinates gRPC endpoint registration, bidirectional `ConsumeStream` loops, reconnect backoff, and graceful shutdown. |

---

## 4. Broker Service Configuration & Management REST API (`ServiceBroker.Net.Service`)

### 4.1 Server Configuration Options (`appsettings.json` / Environment Variables)

```csharp
#nullable enable

namespace ServiceBroker.Net.Service.Configuration;

public enum ProvisioningMode
{
    AutoCreate = 0,
    ValidateOnly = 1,
    None = 2
}

public sealed class SqlServerTransportOptions
{
    public string ConnectionString { get; set; } = string.Empty;
    public string SchemaName { get; set; } = "sb";
    public string ServicePrefix { get; set; } = "//servicebroker.net";
    public string BrokerServiceName { get; set; } = "broker";
    public string? ReplyEndpointName { get; set; }
    public ProvisioningMode ProvisioningMode { get; set; } = ProvisioningMode.AutoCreate;
    public bool SkipBrokerReadinessCheck { get; set; }
    public int MaxTotalSqlReceiveWorkers { get; set; } = 64;
    public int DefaultDialogPoolSize { get; set; } = 16;
    public TimeSpan MaxDialogAge { get; set; } = TimeSpan.FromHours(1);
    public long MaxMessagesPerDialog { get; set; } = 10_000;
    public int MaxMulticastBatchSize { get; set; } = 64;
    public TimeSpan SubscriptionCacheTtl { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan DeliveryLeaseTimeout { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan MaxDeliveryLeaseDuration { get; set; } = TimeSpan.FromMinutes(5);
    public TimeSpan SlowConsumerWarningThreshold { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);
    public int MaxMessageSizeBytes { get; set; } = 4 * 1024 * 1024;
    public bool StrictOrderingMode { get; set; }
    public bool LogMessagePayloads { get; set; }
    public IDictionary<string, EndpointRoutingOptions> EndpointRoutes { get; } =
        new Dictionary<string, EndpointRoutingOptions>(StringComparer.OrdinalIgnoreCase);
}

public sealed class EndpointRoutingOptions
{
    public bool EnableDialogEncryption { get; set; }
    public Guid? RemoteBrokerInstanceGuid { get; set; }
    public int? DialogPoolSizeOverride { get; set; }
    public Guid? RelatedConversationGroupId { get; set; }
}

public sealed class ManagementOptions
{
    public bool EnableWebUi { get; set; } = true;
    public bool EnableOpenApi { get; set; } = true;
    public bool ReadOnlyMode { get; set; }
    public bool EnablePayloadInspection { get; set; } // Default false (NFR-011)
    public bool AllowAdministrativeDialogCleanup { get; set; } // Explicit opt-in for WITH CLEANUP (ADR-012)
}

public sealed class ServiceBrokerHealthCheckOptions
{
    public int DegradedTransmissionQueueThreshold { get; set; } = 100;
    public int? DegradedDeadLetterQueueThreshold { get; set; }
    public bool CheckTransmissionQueue { get; set; } = true;
}
```

### 4.2 Management & Diagnostics HTTP REST/OpenAPI API (`FR-049`)

All endpoints live on the HTTP control-plane listener (unauthenticated, internal network only per `ADR-012` & `SPEC-10`):

| Method & Route | Purpose | Notes |
| :--- | :--- | :--- |
| `GET /` | Unauthenticated Pipeline Monitoring & Operations WebUI (`FR-048`) | Renders topology graph, queues, metrics, DLQ ops, script export. |
| `GET /health/live` | Liveness probe (`FR-042`, `NFR-021`) | Process alive check. |
| `GET /health/ready` | Readiness probe (`FR-042`, `NFR-021`) | SQL connectivity, `is_broker_enabled`, queue `is_receive_enabled`, transmission errors. |
| `GET /api/v1/diagnostics/overview` | Live pipeline snapshot | Endpoints, queues, depths, `is_receive_enabled`, `sys.conversation_endpoints` histogram, `sys.transmission_queue` errors, connected gRPC clients & active credits. |
| `GET /api/v1/topology/script?grantRole={role}` | Deterministic offline T-SQL script export (`NFR-020`) | Idempotent DDL + optional least-privilege `GRANT` script; zero credentials. |
| `POST /api/v1/topology/validate` | Live `ValidateOnly` catalog audit | Reports missing objects or schema version mismatch. |
| `GET /api/v1/endpoints/{name}/dlq?maxCount=50` | Peek native DLQ entries | Returns metadata only by default; `payload`/`rawBodyBase64` only when `EnablePayloadInspection = true`. |
| `POST /api/v1/endpoints/{name}/dlq/replay` | Transactional DLQ replay (`RECEIVE` from DLQ + `SEND` to original endpoint) | Supports count limit or specific `messageIds`; blocked if `ReadOnlyMode = true`. |
| `DELETE /api/v1/endpoints/{name}/dlq` | Transactional DLQ purge | Requires explicit confirmation body; blocked if `ReadOnlyMode = true`. |
| `GET /api/v1/subscriptions` | List durable `[sb].[Subscriptions]` | MessageType URN -> SubscriberService mappings. |
| `DELETE /api/v1/subscriptions` | Permanently retire an obsolete subscription row | Blocked if `ReadOnlyMode = true`. |
| `POST /api/v1/admin/cleanup-dialogs` | Gated administrative `END CONVERSATION WITH CLEANUP` | Requires `AllowAdministrativeDialogCleanup = true`, `confirmForce = true`, and `olderThanMinutes > 0` (`ADR-003`, `ADR-012`). |

---

## 5. `ServiceBroker.Net.TestBench` REST API & MCP Tool Contract (`FR-050`, `FR-051`)

Hosted in the non-production `ServiceBroker.Net.TestBench` Linux container connecting to both SQL Server and `ServiceBroker.Net.Service`:

| Interface | Endpoint / Tool | Capability |
| :--- | :--- | :--- |
| **REST (OpenAPI)** | `GET /api/testbench/sql/diagnostics` | Direct inside-view SQL query of `sys.service_queues`, `sys.conversation_endpoints`, `sys.transmission_queue`, `[sb].[DialogPool]`, `[sb].[Subscriptions]`, `[sb].[DelayedRetryState]`. |
| **REST (OpenAPI)** | `POST /api/testbench/messages/seed` | Seeds typed, raw, malformed, expired, or partitioned messages via `ServiceBroker.Net.Client` (or direct SQL for corrupt-byte testing). |
| **REST (OpenAPI)** | `POST /api/testbench/consumers/configure` & `GET /api/testbench/consumers/{endpoint}/captured` | Attaches controllable dynamic test consumers (succeed, fail `N` times, delay, respond, fault, throw) and retrieves captured deliveries for E2E assertions. |
| **REST (OpenAPI)** | `POST /api/testbench/faults/{action}` | Guarded fault injection (`disable-queue`, `enable-queue`, `kill-worker-spids`, `new-broker`, `break-dialog`, `reset-test-db`; enforces `NFR-022` test-DB prefix guard). |
| **MCP (`/mcp`, Streamable HTTP)** | `get_pipeline_overview`, `query_sql_broker_dmvs`, `peek_dlq`, `seed_test_messages`, `configure_test_consumer`, `get_captured_deliveries`, `replay_dlq`, `inject_guarded_fault` | Streamable HTTP MCP tools backed by the same TestBench services and `NFR-022` safety guards so AI Agents can diagnose and drive E2E scenarios safely. |

---

## 6. Complete Client Usage Examples (`ServiceBroker.Net.Client`)

### 6.1 Dependency Injection & Configuration (`Program.cs`)

```csharp
#nullable enable
using System.ComponentModel.DataAnnotations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using ServiceBroker.Net;
using ServiceBroker.Net.Client;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri(
            builder.Configuration["ServiceBroker:GrpcAddress"] ?? "http://servicebroker-service:5001");
        opt.ApplicationName = "orders-worker";
    });

    cfg.UseImmediateRetry(r => r
        .Exponential(
            retryLimit: 3,
            minInterval: TimeSpan.FromMilliseconds(100),
            maxInterval: TimeSpan.FromSeconds(2))
        .Ignore<ValidationException>());

    cfg.UseDelayedRedelivery(r => r
        .Intervals(
            TimeSpan.FromSeconds(10),
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(5)));

    cfg.AddConsumer<OrderSubmittedConsumer>();
    cfg.AddConsumer<CheckInventoryConsumer>();
    cfg.AddRequestClient<CheckInventoryRequest>("inventory", timeout: TimeSpan.FromSeconds(15));

    cfg.ReceiveEndpoint("orders", endpoint =>
    {
        endpoint.ConcurrencyLimit = 8;
        endpoint.ReceiveBatchSize = 1;
        endpoint.ConfigureConsumer<OrderSubmittedConsumer>();
    });

    cfg.ReceiveEndpoint("inventory", endpoint =>
    {
        endpoint.ConcurrencyLimit = 4;
        endpoint.ConfigureConsumer<CheckInventoryConsumer>();
    });
});

builder.Services.AddHealthChecks()
    .AddServiceBrokerClientHealthCheck(
        name: "servicebroker-client",
        tags: ["ready", "messaging"]);
```

### 6.2 Message Contracts (Shared Library Referencing Only `ServiceBroker.Net.Abstractions`)

```csharp
#nullable enable
using ServiceBroker.Net;

[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(Guid OrderId, string CustomerId, decimal TotalAmount);

[MessageType("urn:message:orders:order-processing-started:v1")]
public sealed record OrderProcessingStarted(Guid OrderId);

[MessageType("urn:message:billing:charge-customer:v1")]
public sealed record ChargeCustomer(Guid OrderId, decimal TotalAmount);

[MessageType("urn:message:inventory:check-inventory:v1")]
public sealed record CheckInventoryRequest(string Sku, int Quantity);

[MessageType("urn:message:inventory:inventory-available:v1")]
public sealed record InventoryAvailable(string Sku, int ReservedQuantity);

[MessageType("urn:message:inventory:inventory-insufficient:v1")]
public sealed record InventoryInsufficient(string Sku, int AvailableQuantity);
```

### 6.3 Publishing, Batching & Point-to-Point Sending

```csharp
// Publish to all subscribed endpoints (native SQL Server multicast SEND executed on ServiceBroker.Net.Service)
await publishEndpoint.PublishAsync(
    new OrderSubmitted(order.Id, order.CustomerId, order.Total),
    ctx =>
    {
        ctx.PartitionKey = order.CustomerId;
        ctx.Headers["x-tenant-id"] = tenantId;
    },
    cancellationToken);

// Atomic batch send (committed in a single SQL transaction inside ServiceBroker.Net.Service)
ISendEndpoint billingEndpoint = await sendEndpointProvider.GetSendEndpointAsync("billing", cancellationToken);
await billingEndpoint.SendBatchAsync(
    orders.Select(o => new ChargeCustomer(o.Id, o.Total)),
    cancellationToken: cancellationToken);
```

### 6.4 Strongly Typed Consumer With Atomic Consume-and-Forward (`FR-047`)

```csharp
#nullable enable
using Microsoft.Extensions.Logging;
using ServiceBroker.Net;

public sealed class OrderSubmittedConsumer(
    IOrderRepository orders,
    ILogger<OrderSubmittedConsumer> logger)
    : IConsumer<OrderSubmitted>
{
    public async Task ConsumeAsync(
        ConsumeContext<OrderSubmitted> context,
        CancellationToken cancellationToken = default)
    {
        OrderSubmitted order = context.Message;
        logger.LogInformation("Processing order {OrderId} (MessageId={MessageId})", order.OrderId, context.MessageId);

        // Idempotent business update keyed by context.MessageId
        await orders.MarkProcessingIdempotentAsync(order.OrderId, context.MessageId, cancellationToken);

        // Downstream publish & send buffer on ConsumeContext and commit ATOMICALLY
        // with SQL RECEIVE inside ServiceBroker.Net.Service upon ACK!
        await context.PublishAsync(new OrderProcessingStarted(order.OrderId), cancellationToken);

        ISendEndpoint billing = await context.GetSendEndpointAsync("billing", cancellationToken);
        await billing.SendAsync(new ChargeCustomer(order.OrderId, order.TotalAmount), cancellationToken);
    }
}
```

### 6.5 Request / Response (Multi-Response)

```csharp
#nullable enable
using ServiceBroker.Net;

public sealed class CheckInventoryConsumer(IInventoryStore store)
    : IConsumer<CheckInventoryRequest>
{
    public async Task ConsumeAsync(
        ConsumeContext<CheckInventoryRequest> context,
        CancellationToken cancellationToken = default)
    {
        int available = await store.GetAvailableAsync(context.Message.Sku, cancellationToken);
        if (available >= context.Message.Quantity)
        {
            await context.RespondAsync(
                new InventoryAvailable(context.Message.Sku, context.Message.Quantity),
                cancellationToken);
        }
        else
        {
            await context.RespondAsync(
                new InventoryInsufficient(context.Message.Sku, available),
                cancellationToken);
        }
    }
}

// Caller invocation via IRequestClient<CheckInventoryRequest>
Response<InventoryAvailable, InventoryInsufficient> response =
    await requestClient.GetResponseAsync<InventoryAvailable, InventoryInsufficient>(
        new CheckInventoryRequest("SKU-100", 5),
        cancellationToken);

if (response.Is<InventoryAvailable>(out Response<InventoryAvailable>? availableResponse))
{
    Console.WriteLine($"Reserved {availableResponse.Message.ReservedQuantity}");
}
else if (response.Is<InventoryInsufficient>(out Response<InventoryInsufficient>? insufficientResponse))
{
    Console.WriteLine($"Only {insufficientResponse.Message.AvailableQuantity} available");
}
```

---

## 7. Exception Hierarchy (`ServiceBroker.Net.Abstractions`)

```csharp
#nullable enable

namespace ServiceBroker.Net;

public abstract class ServiceBrokerException(string message, Exception? innerException = null)
    : Exception(message, innerException);

public sealed class ServiceBrokerConfigurationException(string message, Exception? innerException = null)
    : ServiceBrokerException(message, innerException);

public sealed class BrokerUnavailableException(string message, Exception? innerException = null)
    : ServiceBrokerException(message, innerException);

public sealed class DeliveryLeaseExpiredException(string deliveryId, TimeSpan leaseDuration)
    : ServiceBrokerException($"Delivery '{deliveryId}' exceeded its broker lease duration ({leaseDuration.TotalSeconds:F1}s) and was rolled back.")
{
    public string DeliveryId { get; } = deliveryId;
    public TimeSpan LeaseDuration { get; } = leaseDuration;
}

public sealed class DuplicateMessageTypeException(string messageTypeUrn, Type firstType, Type secondType)
    : ServiceBrokerException($"Logical message type '{messageTypeUrn}' is mapped to both '{firstType.FullName}' and '{secondType.FullName}'.")
{
    public string MessageTypeUrn { get; } = messageTypeUrn;
    public Type FirstType { get; } = firstType;
    public Type SecondType { get; } = secondType;
}

public sealed class ServiceBrokerNotEnabledException(string databaseName)
    : ServiceBrokerException($"SQL Server Service Broker is disabled on database '{databaseName}'. Run: ALTER DATABASE [{databaseName}] SET ENABLE_BROKER;")
{
    public string DatabaseName { get; } = databaseName;
}

public sealed class ServiceBrokerUnsupportedEngineException(int engineEdition, string message)
    : ServiceBrokerException(message)
{
    public int EngineEdition { get; } = engineEdition;
}

public sealed class TopologyValidationException(string message, IReadOnlyList<string> missingObjects)
    : ServiceBrokerException(message)
{
    public IReadOnlyList<string> MissingObjects { get; } = missingObjects;
}

public sealed class IncompatibleSchemaVersionException(int databaseVersion, int maxSupportedVersion)
    : ServiceBrokerException($"Database schema version {databaseVersion} is newer than maximum supported service schema version {maxSupportedVersion}.")
{
    public int DatabaseVersion { get; } = databaseVersion;
    public int MaxSupportedVersion { get; } = maxSupportedVersion;
}

public sealed class MessageTooLargeException(int actualSizeBytes, int maxAllowedBytes)
    : ServiceBrokerException($"Serialized message size ({actualSizeBytes} bytes) exceeds MaxMessageSizeBytes ({maxAllowedBytes} bytes).")
{
    public int ActualSizeBytes { get; } = actualSizeBytes;
    public int MaxAllowedBytes { get; } = maxAllowedBytes;
}

public sealed class MessageSerializationException(string message, Exception? innerException = null)
    : ServiceBrokerException(message, innerException);

public sealed class QueueDisabledException(string queueName, Exception? innerException = null)
    : ServiceBrokerException($"Service Broker queue '{queueName}' is disabled (is_receive_enabled = 0).", innerException)
{
    public string QueueName { get; } = queueName;
}

public sealed class RequestTimeoutException(Guid requestMessageId, TimeSpan timeout)
    : ServiceBrokerException($"Request '{requestMessageId}' timed out after {timeout.TotalMilliseconds:F0} ms.")
{
    public Guid RequestMessageId { get; } = requestMessageId;
    public TimeSpan Timeout { get; } = timeout;
}

public sealed class RequestFaultException(
    Guid requestMessageId,
    string remoteExceptionType,
    string remoteMessage,
    string? errorCode = null)
    : ServiceBrokerException($"Remote consumer faulted request '{requestMessageId}' ({remoteExceptionType}): {remoteMessage}")
{
    public Guid RequestMessageId { get; } = requestMessageId;
    public string RemoteExceptionType { get; } = remoteExceptionType;
    public string RemoteMessage { get; } = remoteMessage;
    public string? ErrorCode { get; } = errorCode;
}
```
