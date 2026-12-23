# Wave 1 — Client Additive Extensibility Seams, Testing Hook & `ServiceBroker.Net.Outbox.Abstractions`

## Goal

Introduce minimal, binary-compatible extensibility seams in `ServiceBroker.Net.Client`, update `ServiceBroker.Net.Testing` to manage `IServiceBrokerHostedService` instances, and create the provider-agnostic packable package `ServiceBroker.Net.Outbox.Abstractions`.

---

## Solution & Build Property Changes

1. **`Directory.Build.props` (edit):**
   - Add optional conditional override matching existing `TestingMinVerVersionOverride` and `ClientMinVerVersionOverride`:
     ```xml
     <MinVerVersionOverride Condition="'$(OutboxMinVerVersionOverride)' != '' and ('$(MSBuildProjectName)' == 'ServiceBroker.Net.Outbox.Abstractions' or '$(MSBuildProjectName)' == 'ServiceBroker.Net.EntityFrameworkCore')">$(OutboxMinVerVersionOverride)</MinVerVersionOverride>
     ```
2. **`ServiceBroker.Net.slnx` (edit):**
   - Add `<Project Path="src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj" />` (keep existing `*.slnx` casing and alphabetical order).
3. **`src/ServiceBroker.Net.Tests/ServiceBroker.Net.Tests.csproj` (edit):**
   - Add `<ProjectReference Include="..\ServiceBroker.Net.Outbox.Abstractions\ServiceBroker.Net.Outbox.Abstractions.csproj" />`.

---

## Part A — Additive Seams in `ServiceBroker.Net.Client`

Preserve `<EnablePackageValidation>true</EnablePackageValidation>` with **zero** breaking changes to existing public types/interfaces (`IServiceBrokerClientConfigurator`, `IReceiveEndpointConfigurator`, etc.). Keep zero EF Core or SQL references.

### New Public Files (1 top-level type per file, file-scoped namespace)
- `src/ServiceBroker.Net.Client/IServiceBrokerHostedService.cs`
  - `public interface IServiceBrokerHostedService : IHostedService { }`
- `src/ServiceBroker.Net.Client/Configuration/IServiceBrokerClientServiceConfigurator.cs`
  - `IServiceCollection Services { get; }`
  - `void ConfigurePostRegistration(Action<IServiceCollection> configure);`
- `src/ServiceBroker.Net.Client/Extensibility/BrokerOutgoingOperationKind.cs`
  - `public enum BrokerOutgoingOperationKind { Send = 1, Publish = 2 }`
- `src/ServiceBroker.Net.Client/Extensibility/PreparedOutgoingEnvelope.cs`
  - Immutable `public sealed record PreparedOutgoingEnvelope(Guid MessageId, BrokerOutgoingOperationKind OperationKind, string EndpointName, string? PartitionKey, string PrimaryMessageType, IReadOnlyList<string> MessageTypes, ReadOnlyMemory<byte> EnvelopeJsonUtf8, DateTimeOffset CreatedAtUtc, string? TraceParent = null, string? TraceState = null);`
- `src/ServiceBroker.Net.Client/Extensibility/IBrokerOutgoingSink.cs`
  - `ValueTask CaptureAsync(PreparedOutgoingEnvelope envelope, CancellationToken cancellationToken = default);`
- `src/ServiceBroker.Net.Client/Extensibility/IBrokerConsumeOutgoingScope.cs`
  - `IBrokerOutgoingSink? CurrentSink { get; }`
  - `ConsumeContext? CurrentConsumeContext { get; }`
  - `string? CurrentEndpointName { get; }`
  - `IDisposable PushSink(IBrokerOutgoingSink sink);`
- `src/ServiceBroker.Net.Client/Extensibility/IBrokerEnvelopePreparer.cs`
  - `PrepareSendAsync<TMessage>(string endpointName, TMessage message, Action<SendContext<TMessage>>? configure, IServiceProvider? activeScopeProvider, IBrokerOutgoingSink sink, CancellationToken cancellationToken = default)`
  - `PrepareSendBatchAsync<TMessage>(string endpointName, IEnumerable<TMessage> messages, Action<SendContext<TMessage>>? configureEach, IServiceProvider? activeScopeProvider, IBrokerOutgoingSink sink, CancellationToken cancellationToken = default)`
  - `PreparePublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>>? configure, IServiceProvider? activeScopeProvider, IBrokerOutgoingSink sink, CancellationToken cancellationToken = default)`
  - `PreparePublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach, IServiceProvider? activeScopeProvider, IBrokerOutgoingSink sink, CancellationToken cancellationToken = default)`
- `src/ServiceBroker.Net.Client/Extensibility/IRawBrokerTransportDispatcher.cs`
  - `int MaxBatchPayloadBytes { get; }`
  - `Task SendRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default);`
  - `Task PublishRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default);`

### New Internal Implementations (`ServiceBroker.Net.Client.Runtime`)
- `BrokerEnvelopePreparer.cs` (`IBrokerEnvelopePreparer`):
  - Singleton backed by `OutgoingMessagePipeline`.
  - Runs global `ISendFilter`/`IPublishFilter` pipelines, `MessageTypeRegistry` URN resolution, `EnvelopeFactory.Create` (`sb-*` validation, UUIDv7, `TimeToLive`, W3C `traceparent`/`tracestate` injection), `IMessageSerializer`, and `MaxMessageSizeBytes` checks, forwarding `PreparedOutgoingEnvelope` (with extracted `TraceParent`/`TraceState` from `envelope.Headers`) to `sink.CaptureAsync(...)` without calling `IBrokerGrpcTransport`.
  - For batch methods, validates each message sequentially and invokes `sink.CaptureAsync(...)` for each surviving item (filter short-circuiting skips capture cleanly).
- `RawBrokerTransportDispatcher.cs` (`IRawBrokerTransportDispatcher`):
  - Singleton wrapping `IBrokerGrpcTransport` and `ServiceBrokerClientOptions`.
  - Converts `PreparedOutgoingEnvelope` directly into internal `OutgoingTransportMessage` without deserializing payload CLR types or re-running `ISendFilter`/`IPublishFilter`.
  - Starts an OpenTelemetry `ActivityKind.Producer` span on `ServiceBrokerDiagnostics.ActivitySource` with `ActivityLink`s parsed via `ServiceBrokerDiagnostics.TryParseTraceContext(env.TraceParent, env.TraceState, out ...)`.
  - Dispatches via `SendAsync`/`SendBatchAsync` or `PublishAsync`/`PublishBatchAsync` (single-item fast path when `Count == 1`).
  - Records `ServiceBrokerMetrics.RecordMessageSent` / `ServiceBrokerMetrics.RecordMessagePublished` using `EndpointName` and `PrimaryMessageType` (zero JSON parsing).

### Updates to Existing `ServiceBroker.Net.Client` Files
- `Configuration/ServiceBrokerClientConfigurator.cs`:
  - Accept `IServiceCollection services` in constructor; implement `IServiceBrokerClientServiceConfigurator`; store post-registration callbacks in FIFO `List<Action<IServiceCollection>>`.
- `Runtime/ConsumeContextAccessor.cs`:
  - Implement `IBrokerConsumeOutgoingScope` (`CurrentSink`, `CurrentConsumeContext => Current`, `CurrentEndpointName`, `PushSink(sink)` returning a disposable scope restorer supporting nested push/pop).
- `Runtime/ClientConsumeContextOfT.cs`:
  - Accept optional `ConsumeContextAccessor? accessor = null` (or resolve from `scopedProvider`).
  - In `PublishInternalAsync`: if `accessor?.CurrentSink is { } sink`, invoke `await sink.CaptureAsync(ToPreparedEnvelope(...), ct)` and **skip** `_outgoingBuffer.AddPublish(...)`.
  - Leave `RespondInternalAsync` untouched so `RespondAsync` always commits on `DeliveryAck`.
- `Runtime/BufferedSendEndpoint.cs`:
  - Accept optional `ConsumeContextAccessor? accessor = null` (or resolve from `scopedProvider`).
  - In `SendInternalAsync`: if `accessor?.CurrentSink is { } sink`, invoke `await sink.CaptureAsync(ToPreparedEnvelope(...), ct)` and **skip** `_outgoingBuffer.AddSend(...)`.
- `Runtime/MessageDispatcher.cs`:
  - In `DispatchTypedAsync<TMessage>`: set and restore `accessor.CurrentEndpointName = endpoint.EndpointName` alongside `accessor.Current = consumeContext`.
  - Change the terminal filter lambda to invoke consumers with `ctx as ConsumeContext<TMessage> ?? consumeContext`.
- `Runtime/ServiceBrokerClientHostedService.cs`:
  - Implement `IServiceBrokerHostedService`.
- `ServiceBrokerClientServiceCollectionExtensions.cs`:
  - Pass `services` into `new ServiceBrokerClientConfigurator(services)`.
  - Register `IBrokerConsumeOutgoingScope` forwarding to scoped `ConsumeContextAccessor`.
  - Register singleton `IBrokerEnvelopePreparer` (`BrokerEnvelopePreparer`) and `IRawBrokerTransportDispatcher` (`RawBrokerTransportDispatcher`).
  - After all core registrations (including `ISendEndpointProvider`, `IPublishEndpoint`, `ServiceBrokerClientHostedService`), execute `configurator.PostRegistrationCallbacks` in FIFO order.

---

## Part B — `ServiceBroker.Net.Testing` Hook

- Update `src/ServiceBroker.Net.Testing/Runtime/ServiceBrokerTestHarness.cs`:
  - Collect `_serviceBrokerHostedServices = [.. hostedServices.OfType<IServiceBrokerHostedService>()]`.
  - In `StartAsync`:
    - Check `IsHostedServiceAlreadyRunning()` to skip starting `ServiceBrokerClientHostedService` if `IHost` already started client streams, while still starting any other `IServiceBrokerHostedService` instances whose lifecycle is idempotent.
  - In `StopCoreAsync`: stop `_serviceBrokerHostedServices` in **reverse** registration order (so delivery/cleanup workers stop cleanly before or alongside the client stream worker) and rely on idempotent `StopAsync`.

---

## Part C — New Packable Project `ServiceBroker.Net.Outbox.Abstractions`

### Project File
- `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`:
  - `<RootNamespace>ServiceBroker.Net.Outbox</RootNamespace>`
  - `<PackageId>ServiceBroker.Net.Outbox.Abstractions</PackageId>`
  - `<Description>Provider-agnostic transactional outbox and consumer inbox contracts, options, records, and OpenTelemetry metrics for ServiceBroker.NET.</Description>`
  - `<IsPackable>true</IsPackable>`
  - `<EnablePackageValidation>true</EnablePackageValidation>`
  - `<GenerateDocumentationFile>true</GenerateDocumentationFile>`
  - `<PackageReadmeFile>README.md</PackageReadmeFile>`
  - `<MinVerTagPrefix>outbox/v</MinVerTagPrefix>`
  - `<None Include="README.md" Pack="true" PackagePath="\" />`
  - References: `..\ServiceBroker.Net.Abstractions\ServiceBroker.Net.Abstractions.csproj` and `MinVer` (`PrivateAssets="All"`) **ONLY**.
- Initial `src/ServiceBroker.Net.Outbox.Abstractions/README.md` (expanded fully in Wave 4).

### Source Files (`namespace ServiceBroker.Net.Outbox;`, 1 top-level type per file)
- `OutboxOperationKind.cs` (`Send = 1`, `Publish = 2`)
- `OutboxMessageRecord.cs` (immutable record matching schema; `DateTimeOffset` UTC timestamps, optional `TraceParent` / `TraceState`)
- `InboxStateRecord.cs` (`Id`, `MessageId`, `EndpointName`, `ReceivedAtUtc`, `ProcessedAtUtc`, `LockId`, `ConcurrencyToken`)
- `OutboxOptions.cs` (defaults: `QueryDelay = 1s`, `QueryMessageLimit = 100`, `LockDuration = 30s`, `DuplicateDetectionWindow = 3d`, `OutboxRetentionWindow = 7d`, `InboxCleanupInterval = 1h`, `CleanupBatchSize = 1000`, `DeliveryRetryBaseDelay = 1s`, `DeliveryRetryMaxDelay = 60s`, `DisableDeliveryService = false`, `DisableInboxCleanupService = false`)
- `IOutboxMessageBuffer.cs` (`ValueTask EnqueueAsync(OutboxMessageRecord message, CancellationToken cancellationToken = default)`)
- `IOutboxStore.cs` (`ClaimBatchAsync`, `MarkDeliveredAsync`, `RecordDeliveryFailureAsync`, `ReleaseLockAsync`, `PurgeDeliveredAsync`)
- `IInboxStore.cs` (`FindAsync`, `PurgeExpiredAsync`)
- `IOutboxDeliveryService.cs` (`Task<int> DeliverNextBatchAsync(CancellationToken cancellationToken = default)`)
- `OutboxConcurrencyException.cs` (deriving from `ServiceBrokerException`)
- `ServiceBrokerOutboxMetrics.cs` (attaches counters directly to `ServiceBrokerMetrics.Meter`: `servicebroker.outbox.enqueued`, `servicebroker.outbox.delivered`, `servicebroker.outbox.delivery_failures`, `servicebroker.inbox.processed`, `servicebroker.inbox.duplicates_skipped`, `servicebroker.inbox.purged`, `servicebroker.outbox.purged`)

---

## Wave 1 Unit Tests

- `src/ServiceBroker.Net.Tests/Unit/ClientExtensibilitySeamTests.cs`:
  - `IServiceBrokerClientServiceConfigurator.ConfigurePostRegistration` runs in FIFO order after core registrations.
  - `IBrokerConsumeOutgoingScope.PushSink` diverts `context.PublishAsync`, `context.GetSendEndpointAsync`, DI `IPublishEndpoint`, and DI `ISendEndpointProvider` to the sink while keeping `context.RespondAsync` on `AtomicOutgoingBuffer` (and `DeliveryAck` carries 0 downstream sends/publishes).
  - `IBrokerEnvelopePreparer` runs send/publish filters, honors filter short-circuiting, rejects `sb-*` headers, preserves polymorphic `MessageTypes` and W3C `traceparent`/`tracestate`.
  - `IRawBrokerTransportDispatcher` dispatches raw envelopes to `InMemoryBrokerGrpcTransport` without re-running filters, emits linked `Activity` spans, and records metrics.
- `src/ServiceBroker.Net.Tests/Unit/OutboxAbstractionsTests.cs`:
  - `OutboxOptions` default values and `ServiceBrokerOutboxMetrics` counter emission on `ServiceBrokerMetrics.Meter`.

---

## Wave 1 Gate

Run sequentially (try sandboxed first; retry with `BypassSandbox: true` keeping identical `toolSummary` if blocked):
1. `dotnet --version` (confirm `10.x`)
2. `dotnet restore`
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
5. `dotnet build --configuration Release --no-restore` and `dotnet pack --configuration Release --no-build` check on `ServiceBroker.Net.Client` and `ServiceBroker.Net.Outbox.Abstractions` (verify zero breaking-change diagnostics and XML doc + `README.md` inclusion)
6. `dotnet test --no-build --filter TestCategory=Unit`
