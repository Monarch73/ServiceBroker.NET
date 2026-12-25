# Wave 1 — Abstractions Fault Contracts, Observers, Formatter & Metrics

## Goal

Add all Feature #09 public contracts to `ServiceBroker.Net.Abstractions` — `Fault`, `Fault<TMessage>`, `FaultExceptionInfo`, `FaultHostInfo`, `ReceiveContext`, all 5 lifecycle observer interfaces, `SendContext.DestinationEndpoint`, deterministic collision-free `urn:fault:{innerUrn}` formatting & polymorphic registry support, and bounded-cardinality OTel metrics — with zero edits to `Client` or `Service` so Wave 1 compiles and packs cleanly in isolation.

> Note: `IBus.Connect*Observer(...)` methods are intentionally deferred to **Wave 2** alongside the `ClientBus` implementation so `ServiceBroker.Net.Client` stays 100% green at the Wave 1 gate.

---

## Files to Create (11)

### 1. `src/ServiceBroker.Net.Abstractions/Messaging/FaultExceptionInfo.cs`
```csharp
namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Sanitized exception metadata captured inside a <see cref="Fault"/> event.
/// </summary>
/// <param name="ExceptionType">CLR full name of the exception type.</param>
/// <param name="Message">Secret-scrubbed exception message (truncated to the broker maximum).</param>
/// <param name="StackTrace">Optional secret-scrubbed stack trace when explicitly enabled by client options.</param>
/// <param name="Source">Optional exception source identifier.</param>
public sealed record FaultExceptionInfo(
    string ExceptionType,
    string Message,
    string? StackTrace = null,
    string? Source = null);
```

### 2. `src/ServiceBroker.Net.Abstractions/Messaging/FaultHostInfo.cs`
```csharp
namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Originating host and endpoint metadata captured when a <see cref="Fault"/> event is published.
/// </summary>
/// <param name="MachineName">Machine name executing the consumer.</param>
/// <param name="ApplicationName">Configured client application name.</param>
/// <param name="ClientInstanceId">Unique client instance identifier.</param>
/// <param name="EndpointName">Receive endpoint name where the failure occurred.</param>
public sealed record FaultHostInfo(
    string MachineName,
    string ApplicationName,
    string ClientInstanceId,
    string EndpointName);
```

### 3. `src/ServiceBroker.Net.Abstractions/Messaging/Fault.cs`
```csharp
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Non-generic base record for fault events emitted after terminal consumer failures.
/// Subscribe to <see cref="Fault"/> as a catch-all alerting or monitoring consumer.
/// </summary>
[MessageType(MessageTypeUrn)]
public record Fault
{
    /// <summary>
    /// Logical URN assigned to catch-all <see cref="Fault"/> subscriptions.
    /// </summary>
    public const string MessageTypeUrn = "urn:message:servicebroker.net:fault:v1";

    /// <summary>
    /// Unique identifier for this fault event.
    /// </summary>
    public required Guid FaultId { get; init; }

    /// <summary>
    /// Identifier of the original message that faulted, if available.
    /// </summary>
    public Guid? FaultedMessageId { get; init; }

    /// <summary>
    /// UTC timestamp when the fault event was created.
    /// </summary>
    public required DateTimeOffset Timestamp { get; init; }

    /// <summary>
    /// Logical URN hierarchy of the faulted message.
    /// </summary>
    public IReadOnlyList<string> FaultedMessageTypes { get; init; } = [];

    /// <summary>
    /// Flattened, sanitized exception chain describing the failure.
    /// </summary>
    public required IReadOnlyList<FaultExceptionInfo> Exceptions { get; init; }

    /// <summary>
    /// Host and endpoint metadata describing where the consumer failed.
    /// </summary>
    public required FaultHostInfo Host { get; init; }
}
```

### 4. `src/ServiceBroker.Net.Abstractions/Messaging/FaultOfT.cs`
```csharp
namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Typed fault event published when a consumer processing <typeparamref name="TMessage"/> fails terminally.
/// </summary>
/// <typeparam name="TMessage">The faulted message contract type.</typeparam>
public sealed record Fault<TMessage> : Fault
    where TMessage : class
{
    /// <summary>
    /// The original message payload that caused the terminal failure.
    /// </summary>
    public required TMessage Message { get; init; }
}
```

### 5. `src/ServiceBroker.Net.Abstractions/Messaging/ReceiveContext.cs`
```csharp
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Context passed to <see cref="IReceiveObserver"/> for each broker message delivery attempt.
/// </summary>
public sealed record ReceiveContext
{
    /// <summary>
    /// Logical receive endpoint name.
    /// </summary>
    public required string EndpointName { get; init; }

    /// <summary>
    /// Native SQL Server Service Broker delivery metadata.
    /// </summary>
    public required ServiceBrokerReceiveInfo BrokerInfo { get; init; }

    /// <summary>
    /// Raw UTF-8 JSON envelope bytes received from the broker.
    /// </summary>
    public required ReadOnlyMemory<byte> Body { get; init; }

    /// <summary>
    /// Parsed canonical message envelope, or <see langword="null"/> when envelope deserialization failed.
    /// </summary>
    public MessageEnvelope? Envelope { get; init; }

    /// <summary>
    /// Indicates whether the sender expects a Request/Response reply on this dialog.
    /// </summary>
    public bool ExpectsResponse { get; init; }

    /// <summary>
    /// UTC timestamp when the client began processing this delivery.
    /// </summary>
    public required DateTimeOffset ReceivedAt { get; init; }

    /// <summary>
    /// Elapsed processing duration populated on <c>PostReceiveAsync</c> and <c>ReceiveFaultAsync</c>.
    /// </summary>
    public TimeSpan Elapsed { get; init; }

    /// <summary>
    /// Cancellation token scoped to the delivery attempt.
    /// </summary>
    public CancellationToken CancellationToken { get; init; }
}
```

### 6–10. Lifecycle Observer Interfaces (One Type Per File, Default No-Op Methods)
- `src/ServiceBroker.Net.Abstractions/Messaging/IBusObserver.cs`:
  - `PreStartAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;`
  - `PostStartAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;`
  - `StartFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken = default) => Task.CompletedTask;`
  - `PreStopAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;`
  - `PostStopAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;`
  - `StopFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken = default) => Task.CompletedTask;`
- `src/ServiceBroker.Net.Abstractions/Messaging/IReceiveObserver.cs`:
  - `PreReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default) => Task.CompletedTask;`
  - `PostReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default) => Task.CompletedTask;`
  - `ReceiveFaultAsync(ReceiveContext context, Exception exception, CancellationToken cancellationToken = default) => Task.CompletedTask;`
- `src/ServiceBroker.Net.Abstractions/Messaging/IConsumeObserver.cs`:
  - `PreConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
  - `PostConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
  - `ConsumeFaultAsync<TMessage>(ConsumeContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
- `src/ServiceBroker.Net.Abstractions/Messaging/ISendObserver.cs`:
  - `PreSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
  - `PostSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
  - `SendFaultAsync<TMessage>(SendContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
- `src/ServiceBroker.Net.Abstractions/Messaging/IPublishObserver.cs`:
  - `PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
  - `PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`
  - `PublishFaultAsync<TMessage>(PublishContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default) where TMessage : class => Task.CompletedTask;`

### 11. `src/ServiceBroker.Net.Tests/Unit/FaultContractAndFormatterUnitTests.cs`
Deterministic unit tests covering:
- Stable `urn:fault:{innerUrn}` formatting for default message types, custom `[MessageType]` URNs, and custom `IMessageTypeNameFormatter`s.
- Deterministic SHA-256 truncation when `FaultUrnPrefix.Length + innerUrn.Length > 256` (output always `<= 256` chars and matches `ValidUrnRegex`).
- `IsFaultUrn` and `IsFaultMessageType` for `Fault`, `Fault<T>`, fault URNs, and non-fault URNs.
- `ServiceBrokerConfigurationException` on nested `Fault<Fault<T>>`, `Fault<Fault>`, and non-`Fault` types annotated with `[MessageType("urn:fault:...")]`.
- Polymorphic `MessageTypeRegistry` URN hierarchy for `Fault<SubmitOrder>` (ends with `Fault.MessageTypeUrn` and includes `urn:fault:<base>` for registered base/interface types).
- `SystemTextJsonMessageSerializer` round-trip for `Fault<SubmitOrder>` and deserializing a `Fault<SubmitOrder>` JSON payload as catch-all `Fault`.
- Default no-op method invocations on all 5 observer interfaces complete synchronously (`IsCompletedSuccessfully`).

---

## Files to Modify (5)

1. [`src/ServiceBroker.Net.Abstractions/Protocol/SendContext.cs`](../../../src/ServiceBroker.Net.Abstractions/Protocol/SendContext.cs)
   - Add `public string? DestinationEndpoint { get; set; }` with XML doc.
2. [`src/ServiceBroker.Net.Abstractions/Protocol/DefaultMessageTypeNameFormatter.cs`](../../../src/ServiceBroker.Net.Abstractions/Protocol/DefaultMessageTypeNameFormatter.cs)
   - Add `public const string FaultUrnPrefix = "urn:fault:";` at the top of the type.
   - Add `FormatFaultUrn(string innerMessageUrn)` (validates `innerMessageUrn`, rejects already-fault URNs, applies `urn:fault:` prefix, deterministically truncates + appends `:{first32HexCharsOfSha256(innerMessageUrn)}` if total length exceeds `MaxUrnLength = 256`).
   - Add `IsFaultUrn(string? urn)` (`urn.StartsWith(FaultUrnPrefix, StringComparison.Ordinal) || string.Equals(urn, Fault.MessageTypeUrn, StringComparison.Ordinal)`).
   - Add `IsFaultMessageType(Type messageType)` (`typeof(Fault).IsAssignableFrom(messageType)`).
   - Handle closed generic `Fault<TInner>` in `FormatMessageType`: reject `Fault<Fault>` / `Fault<Fault<T>>`, format `TInner`, and return `FormatFaultUrn(innerUrn)`.
   - Reject explicit `[MessageType("urn:fault:...")]` on non-`Fault` types with `ServiceBrokerConfigurationException`.
3. [`src/ServiceBroker.Net.Abstractions/Protocol/MessageTypeRegistry.cs`](../../../src/ServiceBroker.Net.Abstractions/Protocol/MessageTypeRegistry.cs)
   - Specialize closed generic `Fault<TInner>`: reject nested `Fault<Fault>` / `Fault<Fault<T>>`, format `TInner` via the configured `IMessageTypeNameFormatter`, emit polymorphic fault URN hierarchy (`[FormatFaultUrn(innerConcrete), FormatFaultUrn(innerBase1), ..., Fault.MessageTypeUrn]`).
   - Reject non-`Fault` types whose resolved URN starts with `FaultUrnPrefix`.
4. [`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs`](../../../src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs)
   - Add `Tags.ServiceBrokerObserverKind = "servicebroker.observer.kind"`.
   - Add `ObserverKinds` static constants: `Bus = "bus"`, `Receive = "receive"`, `Consume = "consume"`, `Send = "send"`, `Publish = "publish"`.
5. [`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs`](../../../src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs)
   - Add counters `servicebroker.faults.published` and `servicebroker.observers.errors`.
   - Add `RecordFaultPublished(string endpointName, string component, long count = 1)` and `RecordObserverError(string observerKind)`.

---

## Deterministic Gate (Wave 1)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --configuration Release --no-restore -o artifacts/pack-check-w1` (inspect success, then delete `artifacts/pack-check-w1`)
5. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
