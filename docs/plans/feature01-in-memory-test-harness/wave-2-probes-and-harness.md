# Wave 2 — Observation Probes, `ITestHarness` Facade & DI Integration

## Goal

Implement the public `ITestHarness` API, thread-safe event-driven observation probe lists, `HarnessConsumeObserverFilter`, `ConsumerTestHarness<TConsumer>`, and `AddServiceBrokerTestHarness(...)`.

---

## Source Files to Create (1 top-level type per file, file-scoped namespace)

### Public (`ServiceBroker.Net.Testing`)
- **Records:**
  - `SentMessageRecord.cs` (`MessageId`, `EndpointName`, `MessageType`, `MessageTypes`, `PartitionKey`, `Message`, `Envelope`, `Timestamp`, `IsBatch`, `IsRequest`, `FromConsumerAck`)
  - `PublishedMessageRecord.cs` (`MessageId`, `MessageType`, `MessageTypes`, `PartitionKey`, `Message`, `Envelope`, `Timestamp`, `SubscriberCount`, `FromConsumerAck`)
  - `ConsumedMessageRecord.cs` (`DeliveryId`, `EndpointName`, `MessageId`, `MessageType`, `MessageTypes`, `Message`, `Envelope`, `ConsumerTypes`, `RetryAttempt`, `RedeliveryAttempt`, `Timestamp`)
  - `FaultedMessageRecord.cs` (`DeliveryId`, `EndpointName`, `MessageId`, `MessageType`, `MessageTypes`, `Message`, `Envelope`, `ConsumerTypes`, `Exception`, `RetryAttempt`, `RedeliveryAttempt`, `Timestamp`)
  - `DeadLetteredMessageRecord.cs` (`EndpointName`, `Reason`, `DeadLetterEnvelope`, `Timestamp`)
- **Probe Interfaces:**
  - `IMessageProbeList<TItem>.cs`:
    - `IReadOnlyList<TItem> Snapshot();`
    - `int Count { get; }`
    - `Task<bool> AnyAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default);`
    - `Task<bool> AnyAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default) where TMessage : class;`
    - `Task<TItem?> FirstOrDefaultAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default);`
    - `Task<IReadOnlyList<TItem>> SelectAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default);`
    - `Task<IReadOnlyList<TItem>> SelectAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default) where TMessage : class;`
    - `void Clear();`
  - `ISentMessageList.cs` (`: IMessageProbeList<SentMessageRecord>`)
  - `IPublishedMessageList.cs` (`: IMessageProbeList<PublishedMessageRecord>`)
  - `IConsumedMessageList.cs` (`: IMessageProbeList<ConsumedMessageRecord>`)
  - `IFaultedMessageList.cs` (`: IMessageProbeList<FaultedMessageRecord>`)
  - `IDeadLetteredMessageList.cs` (`: IMessageProbeList<DeadLetteredMessageRecord>`)
- **Harness Interfaces:**
  - `IConsumerTestHarness.cs` — `IConsumerTestHarness<TConsumer> where TConsumer : class` exposing `Consumed` (`IConsumedMessageList`) and `Faulted` (`IFaultedMessageList`).
  - `ITestHarness.cs`:
    - `IBus Bus { get; }`
    - `ISentMessageList Sent { get; }`
    - `IPublishedMessageList Published { get; }`
    - `IConsumedMessageList Consumed { get; }`
    - `IFaultedMessageList Faulted { get; }`
    - `IDeadLetteredMessageList DeadLettered { get; }`
    - `TimeProvider TimeProvider { get; }`
    - `Task StartAsync(CancellationToken cancellationToken = default);`
    - `Task StopAsync(CancellationToken cancellationToken = default);`
    - `IConsumerTestHarness<TConsumer> GetConsumerHarness<TConsumer>() where TConsumer : class;`
    - `IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null) where TRequest : class;`
    - `Task InjectRawEnvelopeAsync(string endpointName, ReadOnlyMemory<byte> rawEnvelopeJsonUtf8, bool expectsResponse = false, CancellationToken cancellationToken = default);`
    - `Task<bool> SimulateDeliveryAbandonAsync(string deliveryId, CancellationToken cancellationToken = default);`
    - `Task<int> GetPendingDeliveryCountAsync(string endpointName, CancellationToken cancellationToken = default);` (or synchronous `int GetPendingDeliveryCount(string endpointName)` — pick clean sync `int GetPendingDeliveryCount(string endpointName)`).
    - `IAsyncDisposable` inheritance.
- **DI Registration:**
  - `ServiceBrokerTestHarnessServiceCollectionExtensions.cs`:
    - `AddServiceBrokerTestHarness(this IServiceCollection services, Action<IServiceBrokerClientConfigurator>? configure = null, Action<TestHarnessOptions>? configureHarness = null)`
    - Supports **both**:
      1. Standalone setup: registers `AddServiceBrokerClient(cfg => { cfg.UseBrokerService(opt => { opt.ServiceAddress = new Uri("http://in-memory.local:5001"); opt.ApplicationName = "test-harness"; }); cfg.AddConsumeFilter<HarnessConsumeObserverFilter>(); configure?.Invoke(cfg); })`
      2. Overriding an existing `AddServiceBrokerClient(...)` registration (e.g., `WebApplicationFactory.ConfigureTestServices` calling `services.AddServiceBrokerTestHarness()`): removes any existing `IBrokerGrpcTransport` descriptor before registering `InMemoryBrokerGrpcTransport`, inserts `HarnessConsumeObserverFilter` if not present, and falls back to transport-level `ACK`/`NACK` observation when the filter wasn't injected.
    - Note: `ServiceBrokerClientConfigurator.AddConsumeFilter<T>()` appends to `GlobalConsumeFilterTypes` — to ensure `HarnessConsumeObserverFilter` runs as the *first* global filter when `configure` also adds filters, invoke `cfg.AddConsumeFilter<HarnessConsumeObserverFilter>()` **before** `configure?.Invoke(cfg)`.
    - When overriding an existing `ClientConfigurationSnapshot`, ensure `HarnessConsumeObserverFilter` is registered as scoped in DI and check whether `GlobalConsumeFilterTypes` contains it.

### Internal (`ServiceBroker.Net.Testing.Observation`)
- `MessageProbeListBase.cs` — `abstract class MessageProbeListBase<TItem>`:
  - Thread-safe list protected by `Lock` (`System.Threading.Lock` in .NET 10 / C# 14).
  - Event-driven `TaskCompletionSource` waiter list (zero polling loops!).
  - **Wall-clock `TimeProvider.System` ONLY** for `TestTimeout` and `TestInactivityTimeout` so frozen manual/`FakeTimeProvider` tests NEVER deadlock.
  - `AnyAsync` / `FirstOrDefaultAsync` / `SelectAsync` wait up to `TestTimeout`; once at least one match exists in `SelectAsync`, wait `TestInactivityTimeout` for additional matches to settle before returning.
  - Typed `AnyAsync<TMessage>` / `SelectAsync<TMessage>` match both exact CLR instance (`item.Message is TMessage`) and polymorphic assignability.
- `SentMessageList.cs`, `PublishedMessageList.cs`, `ConsumedMessageList.cs`, `FaultedMessageList.cs`, `DeadLetteredMessageList.cs`.
- `ConsumerTestHarness.cs` (`ConsumerTestHarness<TConsumer>`): filtered live view over `Consumed` and `Faulted` where `ConsumerTypes.Contains(typeof(TConsumer))`.
- `HarnessMessageDeserializer.cs`: safe best-effort envelope & payload deserializer using `MessageTypeRegistry` + `IMessageSerializer` (never throws on corrupt/unknown envelopes).
- `HarnessConsumeObserverFilter.cs` (`IConsumeFilter`): resolves the matching `ConsumerTypes` for `(context.BrokerInfo.ServiceName, messageType)` from `ClientConfigurationSnapshot`, calls `next()`, records `ConsumedMessageRecord` on success or `FaultedMessageRecord` on exception, and rethrows untouched.

### Internal (`ServiceBroker.Net.Testing.Runtime`)
- `ServiceBrokerTestHarness.cs` (`ITestHarness`, `IAsyncDisposable`):
  - Idempotent `StartAsync` / `StopAsync` / `DisposeAsync` coordinating all `IHostedService` registrations matching `ServiceBrokerClientHostedService` (safe whether started manually via `harness.StartAsync()` or through `IHost.StartAsync()`).
  - Wires `InMemoryBrokerState` observation hooks directly to `Sent`, `Published`, `DeadLettered` (and transport-level fallback for `Consumed`/`Faulted` if `HarnessConsumeObserverFilter` was not in `GlobalConsumeFilterTypes`).

---

## Wave 2 Gate

Run sequentially:
1. `dotnet format --verify-no-changes --no-restore`
2. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
3. `dotnet test --no-build --filter TestCategory=Unit`
