# Wave 2B: `ServiceBroker.Net.Client` Duplication & Constants Remediation

- **Execution Order:** Wave 2B of 4 (runs **sequentially after Wave 2A** per User Decision #3, before Wave 3).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Waves 1 and 2A must be green. Read [`README.md`](./README.md) and [`wave-1-abstractions.md`](./wave-1-abstractions.md).

---

## Package Validation Guardrails (`ServiceBroker.Net.Client.csproj`)

- `<EnablePackageValidation>true</EnablePackageValidation>` and `<GenerateDocumentationFile>true</GenerateDocumentationFile>` are enabled.
- All additions to `ServiceBrokerClientDefaults` and `ServiceBrokerClientOptions` MUST be **strictly additive** with XML doc comments.
- **DO NOT** convert `ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes` (`public static int` property) into a `const` field, and **DO NOT** alter `DefaultServiceAddress` signature (`ArchitectureGuardTests.cs:97-98`).

---

## Part 1: Client Defaults, Additive Keep-Alive Options & Hoisted Constants

### 1.1 Expand `src/ServiceBroker.Net.Client/ServiceBrokerClientDefaults.cs` (Additive Only)
Add public constants / `static readonly` fields (keeping `DefaultServiceAddress` and `DefaultMaxMessageSizeBytes` untouched):
- `DefaultMaxBatchPayloadBytes = 16 * 1024 * 1024`
- `DefaultRequestTimeout = TimeSpan.FromSeconds(30)`
- `DefaultShutdownTimeout = TimeSpan.FromSeconds(30)`
- `DefaultDeliveryLeaseHeartbeatInterval = TimeSpan.FromSeconds(10)`
- `DefaultReconnectMinDelay = TimeSpan.FromMilliseconds(500)`
- `DefaultReconnectMaxDelay = TimeSpan.FromSeconds(30)`
- `DefaultApplicationName = "servicebroker-client"`
- `DefaultHealthCheckName = "servicebroker-client"` (also use as default parameter on `AddServiceBrokerClientHealthCheck` — identical IL metadata)
- `DefaultConcurrencyLimit = 1`
- `DefaultReceiveBatchSize = 1`
- `DefaultReceiveWaitTimeout = TimeSpan.FromSeconds(5)`
- `DefaultPoisonRollbackThreshold = 3`
- `MaxReceiveBatchSize = 1_000`
- `SqlServerPoisonRollbackLimit = 5`
- `MaxPoisonRollbackThreshold = 4`
- `MinDelayedRedeliveryInterval = TimeSpan.FromSeconds(1)` (and `MinDelayedRedeliverySeconds = 1`)
- `GrpcFramingHeadroomBytes = 256 * 1024`
- `DefaultGrpcKeepAlivePingDelay = TimeSpan.FromSeconds(60)`
- `DefaultGrpcKeepAlivePingTimeout = TimeSpan.FromSeconds(30)`

### 1.2 Additive Tuning Properties on `src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptions.cs`
- Add with XML docs and defaults from `ServiceBrokerClientDefaults`:
  - `GrpcKeepAlivePingDelay` (default `60s`)
  - `GrpcKeepAlivePingTimeout` (default `30s`)
- Validate both `> TimeSpan.Zero` in `ServiceBrokerClientConfigurator.cs`.
- Wire both into `GrpcBrokerTransport.cs` (`L44-45`).
- Wire `ServiceBrokerClientDefaults` defaults into `ServiceBrokerClientOptions` (`L23-41`) and `ServiceBrokerClientConfigurator` (`L233, 275-284, 363-367`), `DelayedRedeliveryConfiguratorImpl` (`L19, 36`), and `MessageDispatcher` (`L300`).

### 1.3 Hoist Scattered Magic Literals & Reuse Wave 1 `Abstractions` Constants
- Replace all duplicated protocol / OTel literals with Wave 1 constants from `ServiceBroker.Net.Abstractions`:
  - `ClientRequestClient.cs:30` -> use `RequestFaultPayload.MessageTypeUrn` (remove local duplicate)
  - `EnvelopeFactory.cs:31, 57` -> use `ServiceBrokerHeaders.ReservedPrefix` and `MessageEnvelope.CurrentVersion`
  - `ClientRequestClient.cs:175, 205` & `ClientConsumeContextOfT.cs:226` -> use `ServiceBrokerHeaders.MessageKinds`
  - `MessageDispatcher.cs:427` -> use `FaultMetadata.MaxFaultMessageLength`
  - `ClientBus.cs`, `ClientConsumeContextOfT.cs`, `ClientRequestClient.cs`, `MessageDispatcher.cs`, `ServiceBrokerClientHostedService.cs` -> use `ServiceBrokerDiagnostics.Tags.MessagingBatchMessageCount`, `Components.Client`, `Operations.*`, `RetryTiers.*`, and `Outcomes.*`
- Hoist internal constants to **top of owning type**:
  - `Configuration/ServiceBrokerClientOptions.cs`: `private const int MaxClientInstanceIdLength = 48;` + `CreateDefaultClientInstanceId()` helper (eliminates magic `33` at L20).
  - `Configuration/ServiceBrokerClientConfigurator.cs`: `private const string EndpointNamePattern = "^[a-z0-9][a-z0-9\\-_]{0,63}$";` (deduplicates `[GeneratedRegex]` and error string at L12 & L353).
  - `Configuration/RetryPolicyDefinition.cs`: `private const int MaxBackoffExponent = 20;`, `private const double MinFallbackStepMs = 1.0;` (`L129-133`).
  - `Runtime/ClientReconnectBackoff.cs`: `private const double MinDelayFloorMs = 1.0;`, `private const int MaxBackoffExponent = 20;` (`L23-25`).
  - `Runtime/ServiceBrokerClientHostedService.cs`: `ImmediateRetryWarningThreshold` (`30s`), `StreamCloseGraceTimeout` (`5s`), `FinalCleanupWaitTimeout` (`2s`), `AdaptiveHeartbeatLeaseMultiplier` (`2`), `MinAdaptiveHeartbeatIntervalMs` (`100.0`), `AdaptiveHeartbeatLeaseDivisor` (`3.0`).
  - `Transport/GrpcBrokerTransport.cs`: `GrpcDeadlineHeadroom` (`5s`, keep exact `+5s` offset per `ClientAndProtocolMajorUnitTests.cs:180-181`), `MinTimeoutMs` (`1`), and in `GrpcBrokerConsumeStream`: `DisposeWriteLockTimeout` (`250ms`), using `ServiceBrokerClientDefaults.GrpcFramingHeadroomBytes` (`256 * 1024`).
  - `Health/ServiceBrokerClientHealthCheck.cs`: top-of-class `private const string` data key constants (`"serviceAddress"`, `"applicationName"`, `"endpointCount"`, `"endpoint:"`).

---

## Part 2: Client Major #5 Logic Deduplication (+ Overlapping Minor #5)

### 2.1 Extract `Runtime/OutgoingMessagePipeline.cs`
Consolidate the single-message and batch outgoing pipelines currently duplicated across 7+ call sites:
- **Single-message sites unified:**
  - `ClientBus.PublishInternalAsync` (`Runtime/ClientBus.cs:197-248`)
  - `GrpcSendEndpoint.SendInternalAsync` (`Runtime/ClientBus.cs:342-392`)
  - `ClientConsumeContext<T>.PublishInternalAsync` (`Runtime/ClientConsumeContextOfT.cs:117-172`)
  - `BufferedSendEndpoint.SendInternalAsync` (`Runtime/ClientConsumeContextOfT.cs:307-362`)
  - `ClientConsumeContext<T>.RespondInternalAsync` (`Runtime/ClientConsumeContextOfT.cs:183-238`)
  - `ClientRequestClient<T>.ExecuteRequestAsync` (`Runtime/ClientRequestClient.cs:122-223`)
- **Batch sites unified:**
  - `ClientBus.PublishBatchInternalAsync` (`Runtime/ClientBus.cs:104-180`)
  - `GrpcSendEndpoint.SendBatchAsync` (`Runtime/ClientBus.cs:271-340`)
- **Also consolidate directly overlapping Client Minor #5:**
  - Extract `ApplyAmbientCorrelation(SendContext target, ConsumeContext? ambient)` inside `OutgoingMessagePipeline` (eliminating 4× duplication in `ClientConsumeContextOfT` and `ClientRequestClient`).
  - Collapse `Runtime/FilterPipelineExecutor.cs:12-79` (`ExecuteSendFiltersAsync`, `ExecutePublishFiltersAsync`, `ExecuteConsumeFiltersAsync`) into one private generic `ExecuteFiltersAsync<TFilter, TContext>` helper.

**Mandatory Behavioral Invariants to Preserve:**
1. `StartClientProduceActivity` **MUST** run *before* `EnvelopeFactory.Create` so `envelope.Headers["traceparent"] == producer.Id` (`Phase10ObservabilityUnitTests.cs:113`).
2. Avoid double `_registry.Register(message.GetType())` per single message; pass the resolved `RegisteredMessageType` or let `OutgoingMessagePipeline` resolve once.
3. **Fix drift in buffered sends/publishes:** `ClientConsumeContext.PublishInternalAsync` and `BufferedSendEndpoint.SendInternalAsync` currently omit `try/catch` + `RecordException` / `ActivityStatusCode.Error` on their Producer activity; unifying through `OutgoingMessagePipeline` makes error recording consistent.
4. **`RespondInternalAsync` mode:** Must run with `startProduceActivity: false` (no separate Producer span for replies), retaining pre-filter `!_expectsResponse` / double-reply lock checks and post-serialization locked `_responseSlot.Set(bytes)` (`Review2ClientFixesUnitTests.cs:516-519`).
5. **Batch lazy activity & `object` registration (`docs/todo3.md` Minor #4):** Defer starting `batchActivity` and registering the message type until the **first** message is enumerated (using `firstMessage.GetType()` when needed), **before** `EnvelopeFactory.Create` runs on item 0 so all items inherit `batchActivity.Id` as `traceparent` and empty batches emit zero phantom spans (`ClientAndProtocolMajorUnitTests.cs:204-331`).
6. **Metrics timing:** Direct transport calls record metrics strictly *after* transport returns cleanly; buffered `ClientConsumeContext` calls record zero metrics during buffering (`ServiceBrokerClientHostedService.cs:501-521` emits them post-ACK).
7. **Filter short-circuiting:** Preserve `InvalidOperationException` in `ClientRequestClient` when a send filter does not invoke `next` (`rawResponse is null`).
8. **Test constructor compatibility:** Keep existing `ClientConsumeContext<T>` (13 & 14 args) and `MessageDispatcher` (6 & 7 args) constructor signatures intact.

### 2.2 Extract `Runtime/PolymorphicPayloadDeserializer.cs`
- Extract `internal static class PolymorphicPayloadDeserializer` with `Deserialize<T>(MessageEnvelope envelope, MessageTypeRegistry registry, IMessageSerializer serializer) where T : class`.
- Replace the verbatim duplicate in:
  - `Runtime/ClientRequestClient.cs:229-243`
  - `Runtime/MessageDispatcher.cs:366-376`
- Keep existing semantics (`!concreteType.IsInterface && !concreteType.IsAbstract && typeof(T).IsAssignableFrom(concreteType)` -> `serializer.DeserializePayload`, propagating `MessageSerializationException`).

---

## Verification Gate (End of Wave 2B)

1. Add `src/ServiceBroker.Net.Tests/Unit/ClientDuplicationAndConstantsUnitTests.cs` covering:
   - `OutgoingMessagePipeline` `ActivityStatusCode.Error` recording on buffered `ClientConsumeContext` failures
   - `traceparent == producer.Id` invariant across single & batch paths
   - Zero phantom Producer Activity on empty `PublishBatchAsync` / `SendBatchAsync`
   - Metric timing (no premature metrics on transport failure or buffering)
   - `PolymorphicPayloadDeserializer` behavior for concrete, interface, and abstract target types
   - `ServiceBrokerClientOptions` `GrpcKeepAlivePingDelay` / `GrpcKeepAlivePingTimeout` defaults & validation
2. Run `dotnet format --verify-no-changes`, `dotnet build --no-restore` (zero warnings, confirming `EnablePackageValidation`), and `dotnet test --no-build --filter "TestCategory=Unit"`.
