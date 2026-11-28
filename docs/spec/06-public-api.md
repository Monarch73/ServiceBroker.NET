# 06 - Public API Specification

**Document ID:** `SPEC-06`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Complete public programming model, .NET 10 / C# 14 interfaces, record/class definitions, generic constraints, fluent configuration DSL, DI lifetimes, health check extensions, exception hierarchy, and idiomatic usage examples.

---

## 1. API Design Philosophy & Dependency Boundaries

- **Familiar to MassTransit Developers:** Core concepts (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `ISendEndpointProvider`, `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `AddServiceBroker`) follow intuitive naming and ergonomics.
- **Honest to SQL Server Service Broker:** Rather than pretending endpoints are RabbitMQ exchanges or AMQP channels, APIs expose Service Broker's native strengths directly—specifically **first-class `SqlConnection` / `SqlTransaction` enlistment**, **`PartitionKey` conversation-group affinity**, **Service Broker endpoint names**, and **explicit provisioning modes**.
- **.NET 10 & C# 14 Idioms:**
  - `#nullable enable` across every public signature and type.
  - Primary constructors, `sealed record` types, `init` / `required` properties, `Guid.CreateVersion7()`, `TimeProvider`, `IReadOnlyDictionary<string, string>`, `ReadOnlyMemory<byte>`, and `params ReadOnlySpan<T>` overloads where appropriate.
  - Explicit `CancellationToken cancellationToken = default` parameter on **every** asynchronous method (`Task` and `ValueTask`).
- **Strict Dependency Boundary:** All public APIs depend **exclusively** on the .NET 10 Base Class Library (`System.*`), `Microsoft.Data.SqlClient`, and `Microsoft.Extensions.*` abstractions (`Microsoft.Extensions.DependencyInjection.Abstractions`, `Microsoft.Extensions.Diagnostics.HealthChecks.Abstractions`, `Microsoft.Extensions.Hosting.Abstractions`, `Microsoft.Extensions.Logging.Abstractions`, `Microsoft.Extensions.Options`). No third-party serialization, ORM, or DI container abstractions appear in public signatures.

---

## 2. Core Public Messaging Contracts (`ServiceBroker.Net.Abstractions`)

### 2.1 Publishing & Point-to-Point Sending

```csharp
#nullable enable
using Microsoft.Data.SqlClient;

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

### 2.2 Transactional Enlistment (Application Transactions)

```csharp
#nullable enable
using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net;

/// <summary>
/// Creates a messaging scope bound directly to an active SQL Server connection and transaction,
/// ensuring application domain writes and Service Broker SEND statements commit atomically.
/// </summary>
public interface ITransactionalBus
{
    /// <summary>
    /// Binds send and publish operations to the specified open <see cref="SqlConnection"/>
    /// and active <see cref="SqlTransaction"/>.
    /// The returned scope MUST NOT commit, roll back, or dispose the caller's connection or transaction.
    /// </summary>
    ITransactionalBusScope UseTransaction(SqlConnection connection, SqlTransaction transaction);
}

/// <summary>
/// Messaging publisher and sender enlisted in a caller-owned SQL Server transaction.
/// </summary>
public interface ITransactionalBusScope : IPublishEndpoint, ISendEndpointProvider
{
    SqlConnection Connection { get; }
    SqlTransaction Transaction { get; }
}
```

### 2.3 Consumers & Consume Context

```csharp
#nullable enable
using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net;

/// <summary>
/// Processes incoming strongly typed messages of type <typeparamref name="TMessage"/>.
/// A fresh DI scope is created per consumed message.
/// </summary>
public interface IConsumer<in TMessage>
    where TMessage : class
{
    Task ConsumeAsync(
        ConsumeContext<TMessage> context,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Untyped metadata, database transaction context, and downstream messaging entry point
/// for a received Service Broker message.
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
    /// Native SQL Server Service Broker queue and dialog metadata for the received message.
    /// </summary>
    ServiceBrokerReceiveInfo BrokerInfo { get; }

    /// <summary>
    /// Exposes the active SQL Server connection and transaction owning this RECEIVE.
    /// Consumers MAY execute domain SQL commands on this transaction so business state
    /// mutations commit or roll back atomically with message consumption.
    /// </summary>
    IServiceBrokerDatabaseContext Database { get; }

    /// <summary>
    /// Sends a response on the current request conversation dialog.
    /// Throws <see cref="InvalidOperationException"/> if the incoming message is not a request expecting a reply.
    /// </summary>
    Task RespondAsync<TResponse>(
        TResponse response,
        CancellationToken cancellationToken = default)
        where TResponse : class;

    /// <summary>
    /// Sends a response on the current request conversation dialog with custom send headers.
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
/// Native SQL Server Service Broker queue metadata for a received message.
/// </summary>
public sealed record ServiceBrokerReceiveInfo(
    Guid ConversationGroupId,
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string ServiceName,
    string ContractName,
    int RetryAttempt,
    int RedeliveryAttempt);

/// <summary>
/// Exposes the active <see cref="SqlConnection"/> and <see cref="SqlTransaction"/>
/// backing the current RECEIVE transaction.
/// </summary>
public interface IServiceBrokerDatabaseContext
{
    SqlConnection Connection { get; }
    SqlTransaction Transaction { get; }
}
```

> **Automatic Enlistment & Context Propagation:** Calling `context.PublishAsync` or `(await context.GetSendEndpointAsync("billing", cancellationToken)).SendAsync` inside a consumer **automatically enlists** in `context.Database.Transaction` and **automatically propagates** `CorrelationId`, sets `CausationId = context.MessageId`, and forwards W3C `traceparent` / `tracestate` headers.

### 2.4 Request / Response

```csharp
#nullable enable
using System.Diagnostics.CodeAnalysis;

namespace ServiceBroker.Net;

/// <summary>
/// Sends strongly typed request messages over dedicated Service Broker dialogs
/// and asynchronously awaits typed responses.
/// </summary>
public interface IRequestClient<in TRequest>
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

/// <summary>
/// Strongly typed response wrapper returned by <see cref="IRequestClient{TRequest}"/>.
/// </summary>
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

/// <summary>
/// Discriminated two-branch response wrapper for multi-response Request/Response contracts.
/// </summary>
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

### 2.5 Send / Publish Contexts & Middleware Filters

```csharp
#nullable enable

namespace ServiceBroker.Net;

/// <summary>
/// Mutable outgoing message metadata configured before serialization and SEND execution.
/// </summary>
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

/// <summary>
/// Middleware filter intercepting incoming message consumption inside the receive scope.
/// </summary>
public interface IConsumeFilter
{
    Task InvokeAsync(
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Middleware filter intercepting outgoing point-to-point SEND operations.
/// </summary>
public interface ISendFilter
{
    Task InvokeAsync(
        SendContext context,
        Func<SendContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Middleware filter intercepting outgoing Publish/Subscribe PUBLISH operations.
/// </summary>
public interface IPublishFilter
{
    Task InvokeAsync(
        SendContext context,
        Func<SendContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}
```

### 2.6 Wire Envelope, Serialization & Schema Versioning Contracts

```csharp
#nullable enable
using System.Text.Json;
using System.Text.Json.Nodes;

namespace ServiceBroker.Net;

/// <summary>
/// Assigns an explicit, CLR-independent logical URN message type identifier to a message contract.
/// </summary>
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

/// <summary>
/// Canonical v1.0 wire message envelope serialized as UTF-8 JSON inside Service Broker message bodies.
/// </summary>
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

/// <summary>
/// Formats logical URN message type identifiers for CLR message contracts without emitting assembly names.
/// </summary>
public interface IMessageTypeNameFormatter
{
    string FormatMessageType(Type messageType);
}

/// <summary>
/// Formats convention-based receive endpoint names from consumer CLR types.
/// </summary>
public interface IEndpointNameFormatter
{
    string FormatEndpointName(Type consumerType);
}

/// <summary>
/// Pluggable envelope and payload serializer (default implementation uses System.Text.Json).
/// </summary>
public interface IMessageSerializer
{
    string ContentType { get; }
    ReadOnlyMemory<byte> SerializeEnvelope(MessageEnvelope envelope);
    MessageEnvelope DeserializeEnvelope(ReadOnlyMemory<byte> body);
    object DeserializePayload(JsonElement payload, Type targetType);
    JsonElement SerializePayload(object message, Type messageType);
}

/// <summary>
/// Transforms an older JSON message payload version into a newer contract schema prior to deserialization.
/// </summary>
public interface IMessageUpcaster
{
    string SourceMessageType { get; }
    string TargetMessageType { get; }
    JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers);
}
```

---

## 3. Configuration & Registration API (`ServiceBroker.Net`)

### 3.1 Dependency Injection & Health Check Extensions

```csharp
#nullable enable
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace ServiceBroker.Net;

public static class ServiceBrokerServiceCollectionExtensions
{
    /// <summary>
    /// Registers ServiceBroker.NET services, consumers, request clients, and hosted receive workers.
    /// </summary>
    public static IServiceCollection AddServiceBroker(
        this IServiceCollection services,
        Action<IServiceBrokerConfigurator> configure);
}

public static class ServiceBrokerHealthCheckBuilderExtensions
{
    /// <summary>
    /// Adds an <see cref="IHealthCheck"/> verifying SQL connectivity, Service Broker readiness,
    /// receive queue status, worker liveness, and optional transmission/DLQ backlog thresholds.
    /// </summary>
    public static IHealthChecksBuilder AddServiceBrokerHealthCheck(
        this IHealthChecksBuilder builder,
        string name = "servicebroker",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null,
        Action<ServiceBrokerHealthCheckOptions>? configure = null);
}
```

### 3.2 Fluent Configuration Interfaces & Option Records

```csharp
#nullable enable
using System.Reflection;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net;

public enum ProvisioningMode
{
    AutoCreate = 0,
    ValidateOnly = 1,
    None = 2
}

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

public interface IServiceBrokerConfigurator
{
    IServiceBrokerConfigurator UseSqlServer(Action<SqlServerTransportOptions> configure);
    IServiceBrokerConfigurator ConfigureJsonOptions(Action<JsonSerializerOptions> configure);
    IServiceBrokerConfigurator UseMessageSerializer<TSerializer>() where TSerializer : class, IMessageSerializer;
    IServiceBrokerConfigurator UseEndpointNameFormatter<TFormatter>() where TFormatter : class, IEndpointNameFormatter;
    IServiceBrokerConfigurator UseMessageTypeNameFormatter<TFormatter>() where TFormatter : class, IMessageTypeNameFormatter;

    IServiceBrokerConfigurator AddMessageUpcaster<TUpcaster>() where TUpcaster : class, IMessageUpcaster;
    IServiceBrokerConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;
    IServiceBrokerConfigurator AddSendFilter<TFilter>() where TFilter : class, ISendFilter;
    IServiceBrokerConfigurator AddPublishFilter<TFilter>() where TFilter : class, IPublishFilter;

    IServiceBrokerConfigurator AddConsumer<TConsumer>() where TConsumer : class;
    IServiceBrokerConfigurator AddConsumers(params ReadOnlySpan<Assembly> assemblies);
    IServiceBrokerConfigurator AddRequestClient<TRequest>(string destinationEndpoint, TimeSpan? timeout = null)
        where TRequest : class;

    IServiceBrokerConfigurator ReceiveEndpoint(string endpointName, Action<IReceiveEndpointConfigurator> configure);
    IServiceBrokerConfigurator ConfigureEndpoints();

    IServiceBrokerConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);
    IServiceBrokerConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);
}

public interface IReceiveEndpointConfigurator
{
    int ConcurrencyLimit { get; set; }
    int ReceiveBatchSize { get; set; }
    TimeSpan ReceiveWaitTimeout { get; set; }
    TimeSpan SlowConsumerWarningThreshold { get; set; }
    bool EnableNativePoisonMessageHandling { get; set; }
    int PoisonRollbackThreshold { get; set; }
    bool StopOnBatchFailure { get; set; }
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

    IRetryConfigurator Handle<TException>(Func<TException, bool>? predicate = null)
        where TException : Exception;
    IRetryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null)
        where TException : Exception;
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

    IDelayedRedeliveryConfigurator Handle<TException>(Func<TException, bool>? predicate = null)
        where TException : Exception;
    IDelayedRedeliveryConfigurator Ignore<TException>(Func<TException, bool>? predicate = null)
        where TException : Exception;
}

public sealed class SqlServerTransportOptions
{
    public string ConnectionString { get; set; } = string.Empty;
    public Func<CancellationToken, ValueTask<SqlConnection>>? ConnectionFactory { get; set; }
    public string SchemaName { get; set; } = "sb";
    public string ServicePrefix { get; set; } = "//servicebroker.net";
    public string ApplicationName { get; set; } = string.Empty;
    public string? ReplyEndpointName { get; set; }
    public ProvisioningMode ProvisioningMode { get; set; } = ProvisioningMode.AutoCreate;
    public bool SkipBrokerReadinessCheck { get; set; }
    public int DefaultDialogPoolSize { get; set; } = 16;
    public TimeSpan MaxDialogAge { get; set; } = TimeSpan.FromHours(1);
    public long MaxMessagesPerDialog { get; set; } = 10_000;
    public int MaxMulticastBatchSize { get; set; } = 64;
    public TimeSpan SubscriptionCacheTtl { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);
    public int MaxMessageSizeBytes { get; set; } = 4 * 1024 * 1024;
    public bool StrictOrderingMode { get; set; }
    public bool IncludeStackTraceInDeadLetters { get; set; }
    public bool IncludeExceptionDetailsInFaults { get; set; }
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

public sealed class ServiceBrokerHealthCheckOptions
{
    public int DegradedTransmissionQueueThreshold { get; set; } = 100;
    public int? DegradedDeadLetterQueueThreshold { get; set; }
    public bool CheckTransmissionQueue { get; set; } = true;
}
```

---

## 4. Dependency Injection Lifetimes

| Service Interface | DI Lifetime | Resolution & Behavior Notes |
| :--- | :--- | :--- |
| `IBus` | **Singleton** | Thread-safe root entry point; borrows pooled `SqlConnection` instances per operation. |
| `ISendEndpointProvider` | **Scoped** | Resolves to the active `ConsumeContext` when inside a consumer `AsyncServiceScope`, or delegates to `IBus` outside a consumer scope—ensuring downstream sends automatically enlist in the active receive `SqlTransaction`. |
| `IPublishEndpoint` | **Scoped** | Same ambient-scope delegation as `ISendEndpointProvider`; prevents accidental non-transactional publishes inside services invoked by consumers. |
| `ITransactionalBus` | **Singleton** | Stateless factory creating lightweight `ITransactionalBusScope` wrappers bound to a caller's `SqlConnection` and `SqlTransaction`. |
| `IRequestClient<TRequest>` | **Scoped** | Automatically propagates ambient `CorrelationId` and W3C `Activity` trace context when resolved in HTTP or consumer scopes. |
| `IConsumer<TMessage>` | **Scoped** | Resolved from a fresh `AsyncServiceScope` created per consumed message and deterministically disposed via `DisposeAsync()`. |
| `IConsumeFilter` / `ISendFilter` / `IPublishFilter` | **Scoped** | Resolved inside the active scope so filters can inject scoped dependencies (`ILogger`, tenant context, etc.). |
| `IMessageSerializer` | **Singleton** | Thread-safe `System.Text.Json` serializer backed by cached `JsonSerializerOptions`. |
| `ServiceBrokerHostedService` | **Singleton (`IHostedService`)** | Coordinates startup validation/provisioning, subscription sync, reply listener, retry timer worker, and receive loops. |

---

## 5. Complete Usage Examples

### 5.1 Dependency Injection & Configuration (`Program.cs`)

```csharp
#nullable enable
using System.ComponentModel.DataAnnotations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using ServiceBroker.Net;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddServiceBroker(cfg =>
{
    cfg.UseSqlServer(sql =>
    {
        sql.ConnectionString = builder.Configuration.GetConnectionString("DefaultConnection")
            ?? throw new InvalidOperationException("Connection string 'DefaultConnection' is required.");
        sql.SchemaName = "sb";
        sql.ApplicationName = "orders-service";
        sql.ProvisioningMode = builder.Environment.IsDevelopment()
            ? ProvisioningMode.AutoCreate
            : ProvisioningMode.ValidateOnly;
        sql.DefaultDialogPoolSize = 16;
        sql.MaxDialogAge = TimeSpan.FromHours(1);
        sql.MaxMessagesPerDialog = 10_000;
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
        endpoint.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
        endpoint.ConfigureConsumer<OrderSubmittedConsumer>();
    });

    cfg.ReceiveEndpoint("inventory", endpoint =>
    {
        endpoint.ConcurrencyLimit = 4;
        endpoint.ConfigureConsumer<CheckInventoryConsumer>();
    });
});

builder.Services.AddHealthChecks()
    .AddServiceBrokerHealthCheck(
        name: "sql-service-broker",
        tags: ["ready", "messaging"]);
```

### 5.2 Message Contracts

```csharp
#nullable enable
using ServiceBroker.Net;

[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(
    Guid OrderId,
    string CustomerId,
    decimal TotalAmount);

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

### 5.3 Publishing Events & Point-to-Point Sending

```csharp
// Publish to all subscribed endpoints using native SQL Server multicast SEND
await publishEndpoint.PublishAsync(
    new OrderSubmitted(order.Id, order.CustomerId, order.Total),
    ctx =>
    {
        ctx.PartitionKey = order.CustomerId;
        ctx.Headers["x-tenant-id"] = tenantId;
    },
    cancellationToken);

// Point-to-point Send to a specific endpoint
ISendEndpoint billingEndpoint = await sendEndpointProvider.GetSendEndpointAsync("billing", cancellationToken);
await billingEndpoint.SendAsync(new ChargeCustomer(order.Id, order.Total), cancellationToken);
```

### 5.4 Atomic Application Transaction Integration (Zero Outbox)

```csharp
using System.Data;
using Microsoft.Data.SqlClient;

await using var connection = new SqlConnection(connectionString);
await connection.OpenAsync(cancellationToken);
await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken);

// 1. Insert domain row using typed SqlParameter bindings (NFR-010)
await using var command = new SqlCommand(
    "INSERT INTO dbo.Orders (Id, CustomerId, Total) VALUES (@Id, @CustomerId, @Total);",
    connection,
    transaction);
command.Parameters.Add("@Id", SqlDbType.UniqueIdentifier).Value = order.Id;
command.Parameters.Add("@CustomerId", SqlDbType.NVarChar, 64).Value = order.CustomerId;
command.Parameters.Add("@Total", SqlDbType.Decimal).Value = order.Total;
await command.ExecuteNonQueryAsync(cancellationToken);

// 2. Publish Service Broker message in the exact same SQL Server transaction
ITransactionalBusScope txBus = transactionalBus.UseTransaction(connection, transaction);
await txBus.PublishAsync(
    new OrderSubmitted(order.Id, order.CustomerId, order.Total),
    cancellationToken);

// 3. Single atomic commit: either both the row and message commit, or neither does
await transaction.CommitAsync(cancellationToken);
```

### 5.5 Strongly Typed Consumer Using Active Receive Transaction

```csharp
#nullable enable
using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net;

public sealed class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger)
    : IConsumer<OrderSubmitted>
{
    public async Task ConsumeAsync(
        ConsumeContext<OrderSubmitted> context,
        CancellationToken cancellationToken = default)
    {
        OrderSubmitted order = context.Message;
        logger.LogInformation("Processing order {OrderId}", order.OrderId);

        // Execute domain SQL in the exact same transaction as RECEIVE
        await using var command = new SqlCommand(
            "UPDATE dbo.Orders SET Status = N'Processing' WHERE Id = @Id;",
            context.Database.Connection,
            context.Database.Transaction);
        command.Parameters.Add("@Id", SqlDbType.UniqueIdentifier).Value = order.OrderId;
        await command.ExecuteNonQueryAsync(cancellationToken);

        // Downstream publish automatically enlists in context.Database.Transaction
        // and propagates CorrelationId + CausationId
        await context.PublishAsync(
            new OrderProcessingStarted(order.OrderId),
            cancellationToken);
    }
}
```

### 5.6 Request / Response (Multi-Response)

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

// Caller invocation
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

## 6. Exception Hierarchy (`ServiceBroker.Net.Abstractions`)

```csharp
#nullable enable

namespace ServiceBroker.Net;

public abstract class ServiceBrokerException(string message, Exception? innerException = null)
    : Exception(message, innerException);

public sealed class ServiceBrokerConfigurationException(string message, Exception? innerException = null)
    : ServiceBrokerException(message, innerException);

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
    : ServiceBrokerException($"Database schema version {databaseVersion} is newer than maximum supported library schema version {maxSupportedVersion}.")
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
