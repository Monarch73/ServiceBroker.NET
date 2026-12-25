# Feature 09 Specification & Execution Plan: Automatic `Fault<T>` Event Publishing & Lifecycle Observers

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/09-fault-events-and-lifecycle-observers.md`](../09-fault-events-and-lifecycle-observers.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` (self-consistency validation; no baseline version pinned) remains enabled across all 5 packable packages (`Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`).
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #09 requires **zero** SQL Server version drops (SQL Server 2019 / 2022 / 2025 / Azure SQL MI all remain supported), **zero** SQL schema changes (`TopologyModel.CurrentSchemaVersion` remains `2`), **zero** new tables/queues/contracts/services, and **zero** DDL or least-privilege grant changes (`Fault<T>` events flow over existing native multicast pub/sub and `[sb].[Subscriptions]`).
- **Wire Protocol:** Strictly additive Protobuf field `repeated OutgoingMessage fault_publishes = 11;` on `DeliveryNack` in [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto).
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`).

---

## 1. Goal & Scope

Deliver MassTransit-grade asynchronous error reaction (`IConsumer<Fault<TMessage>>` and catch-all `IConsumer<Fault>`) committed **atomically in the same SQL Server transaction** as terminal Dead-Letter Queue (DLQ) routing, together with five lightweight, exception-isolated async lifecycle observers (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`), with full parity in `ServiceBroker.Net.Testing` (`ITestHarness`) and strict ACL and fault-loop security guardrails.

### In Scope
- **`ServiceBroker.Net.Abstractions`:**
  - `Fault` (non-generic base record for catch-all fault subscriptions), `Fault<TMessage>` (concrete `sealed record : Fault`), `FaultExceptionInfo`, `FaultHostInfo`, and `ReceiveContext` in `ServiceBroker.Net.Messaging`.
  - Five async lifecycle observer interfaces (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`) with default no-op implementations (`=> Task.CompletedTask;`).
  - Dynamic runtime observer connection methods (`Connect*Observer` returning `IDisposable`) on `IBus` (added in Wave 2 alongside `ClientBus` implementation).
  - Additive `DestinationEndpoint` property on `SendContext`.
  - Deterministic, collision-free `Fault<T>` URN formatting (`urn:fault:{innerUrn}` with SHA-256 overflow truncation `<= 256` chars), reserved-prefix anti-spoofing, and nested `Fault<Fault<T>>` / `Fault<Fault>` rejection in `DefaultMessageTypeNameFormatter` and `MessageTypeRegistry` (with automatic polymorphic fault URN hierarchy ending in `Fault.MessageTypeUrn`).
  - Bounded-cardinality OTel metrics (`servicebroker.faults.published`, `servicebroker.observers.errors`) and `ServiceBrokerDiagnostics.Tags.ServiceBrokerObserverKind` / `ObserverKinds`.
- **`protos/servicebroker/v1/broker.proto`:**
  - Additive `repeated OutgoingMessage fault_publishes = 11;` on `DeliveryNack`.
- **`ServiceBroker.Net.Client`:**
  - `PublishFaults` opt-in policy (`ServiceBrokerClientOptions.PublishFaults`, default `false`; per-endpoint `bool?` override on `IReceiveEndpointConfigurator` and `ConsumerDefinition<TConsumer>` with precedence `Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`).
  - `FaultEventFactory` building sanitized, trace-linked `Fault<TMessage>` envelopes on terminal `DeadLetter` failures with client-side fault-of-fault suppression and `MessageTooLargeException` / `MessageSerializationException` graceful DLQ fallback.
  - Polymorphic `Fault<TBase>` projection in `PolymorphicPayloadDeserializer`.
  - Split `BrokerObserverRegistry` (zero DI observer dependencies; prevents circular DI when observers inject `IBus`) + `BrokerObserverHub` (lock-free `Volatile.Read` snapshot iteration, per-observer exception isolation with secret scrubbing, `EventId 6004`, and `servicebroker.observers.errors`).
  - Fluent `Add*Observer<TObserver>()` methods on `IServiceBrokerClientConfigurator` (`TryAddEnumerable` `Singleton` registration), automatic discovery of DI-registered `IEnumerable<I*Observer>`, and runtime `IBus.Connect*Observer(...)`.
  - Observer invocations wired into `ServiceBrokerClientHostedService`, `MessageDispatcher`, and `OutgoingMessagePipeline` (single, batch, scheduled, request, response, and fault publish).
- **`ServiceBroker.Net.Service`:**
  - `DeliveryNackPayload.FaultPublishes` mapping in `GrpcConsumeStreamSession`.
  - Atomic DLQ + `Fault<T>` multicast commit inside `MessageSettlementProcessor.ProcessDeadLetterAsync` on the exact same SQL `RECEIVE` transaction.
  - Defense-in-depth Layer 1 validation (exact derived fault URN match against `parsedEnvelope`, size limits, non-null & non-fault `parsedEnvelope`, `sb-message-kind == "fault"`) and Layer 2 Feature #04 ACL integration (`GrpcSecurityOptions.ImplicitFaultPublishForConsumers`, default `true`, exposed cleanly via `IBrokerAuthorizer.AuthorizeFaultPublish`).
  - New `ServiceBrokerLogEventIds`: `FaultEventPublished = 3004`, `FaultPublishValidationRejected = 3005`.
- **`ServiceBroker.Net.Testing`:**
  - In-memory `FaultPublishes` handling in `InMemoryBrokerState.ProcessNack` so `harness.Published.AnyAsync<Fault<T>>()`, `harness.Published.AnyAsync<Fault>()`, `IConsumer<Fault<T>>`, `IConsumer<Fault>`, and all 5 lifecycle observers work seamlessly without Docker/SQL.
- **Documentation & Verification:**
  - Dedicated docs wave updating root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, `docs/spec/08-reliability.md`, and `docs/operations-runbook.md`.
  - Unit tests, real SQL Server Testcontainers E2E integration tests, `ArchitectureGuardTests`, Release build + 5-package `.nupkg` audit, and parallel dual read-only review.

### Out of Scope
- `ServiceBroker.Net.Service` WebUI ([`monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html)) and Management REST API changes (fault events are standard pub/sub events and already surface in subscriptions/diagnostics; no browser E2E step required for Feature #09).
- Server-side `Fault<T>` synthesis inside `PoisonMessageGuard` (Tier 3 crash-loop quarantine where client never sent a `DeliveryNack` — `Service` remains payload-agnostic).
- Publishing `Fault<T>` for Request/Response RPC faults (`IRequestClient<T>` receives `RequestFaultPayload` directly on the dialog without dead-lettering), expired messages, unhandled messages, or envelope/payload deserialization failures (where `TMessage` cannot be materialized).
- Scoped lifetime observers (observers are strictly `Singleton`; scoped per-message middleware remains `IConsumeFilter` / `ISendFilter` / `IPublishFilter`).

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (`Fault` Contracts & Serialization):** `Fault`, `Fault<TMessage> : Fault`, `FaultExceptionInfo`, `FaultHostInfo`, and `ReceiveContext` compile with full XML docs, follow `RCS1060`/`IDE0130`/`IDE0161`, pass `EnablePackageValidation`, and round-trip cleanly through `SystemTextJsonMessageSerializer` (including deserializing a `Fault<SubmitOrder>` JSON payload as catch-all `Fault`).
2. **AC-2 (Deterministic, Collision-Free Fault URNs):** `DefaultMessageTypeNameFormatter.FormatMessageType(typeof(Fault<T>))` and `MessageTypeRegistry.Register<Fault<T>>()` produce deterministic `urn:fault:{innerUrn}` URNs (working with default URNs, `[MessageType]` overrides, and custom `IMessageTypeNameFormatter`s), truncate URNs exceeding `256` chars with a deterministic SHA-256 suffix, reject nested `Fault<Fault<T>>` / `Fault<Fault>` and non-fault types spoofing `urn:fault:` with `ServiceBrokerConfigurationException`, and emit the full polymorphic fault hierarchy ending with `Fault.MessageTypeUrn` (`"urn:message:servicebroker.net:fault:v1"`).
3. **AC-3 (`PublishFaults` Opt-In & Precedence):** `ServiceBrokerClientOptions.PublishFaults` defaults to `false` (zero `Fault<T>` events built or sent). Effective policy follows `Global Defaults < ConsumerDefinition<T>.PublishFaults < Explicit ReceiveEndpoint.PublishFaults`, supporting both per-endpoint opt-in (`true`) and opt-out (`false`).
4. **AC-4 (Atomic DLQ + `Fault<T>` Commit):** When `PublishFaults` is enabled and a non-RPC consumer fails terminally (exhausting Tier 1 immediate retries and Tier 2 delayed redeliveries, or throwing a non-retryable exception), `Client` attaches `Fault<TMessage>` to `DeliveryNack.fault_publishes`, and `Service` writes the DLQ entry and multicasts `Fault<TMessage>` inside **one single SQL Server transaction** (on rollback, neither DLQ nor fault event commits).
5. **AC-5 (Subscriber Ergonomics & Polymorphism):** Subscribed `IConsumer<Fault<SubmitOrder>>`, polymorphic `IConsumer<Fault<IOrderEvent>>` (when concrete `SubmitOrder` is registered), and catch-all `IConsumer<Fault>` automatically register matching SQL subscriptions and receive fault events carrying `FaultId`, `FaultedMessageId`, `Timestamp`, `FaultedMessageTypes`, `Exceptions`, `Host`, `Message`, propagated `CorrelationId`/`CausationId`/`ConversationId`/`PartitionKey`, W3C `traceparent`, and `sb-original-message-id`/`sb-original-endpoint`/`sb-message-kind="fault"` headers.
6. **AC-6 (Redaction & Secret Scrubbing):** `FaultExceptionInfo.StackTrace` is `null` by default and populated ONLY when `ServiceBrokerClientOptions.IncludeStackTraceInDeadLetters == true`. Both `Message` (truncated to `2048` chars) and `StackTrace` are scrubbed via `SensitiveDataRedactor.ScrubSecrets`. Exception chains (`InnerException` and `AggregateException.InnerExceptions`) are flattened up to depth `16`.
7. **AC-7 (5-Layer Fault-of-Fault Suppression):** When an `IConsumer<Fault<T>>` or `IConsumer<Fault>` fails terminally (even on an endpoint with `PublishFaults = true`), NO `Fault<Fault<T>>` or secondary `Fault` event is emitted (suppressed by CLR type, URN, and `sb-message-kind="fault"` checks on client, plus server-side validation and registration-time rejection); the failed fault message dead-letters directly.
8. **AC-8 (Non-Emission & Graceful Size Fallback):** Deserialization failures, expired messages, unhandled messages, Request/Response `RequestFault` deliveries, and host-shutdown cancellations never emit `Fault<T>`. If constructing/serializing `Fault<T>` exceeds `MaxMessageSizeBytes` (or fails serialization), the client logs `EventId 6002`, invokes `IPublishObserver.PublishFaultAsync`, and still dead-letters cleanly without `fault_publishes`.
9. **AC-9 (Server-Side `fault_publishes` Validation & Feature #04 ACL Security):** `MessageSettlementProcessor` validates every item in `DeliveryNack.fault_publishes` BEFORE savepoint rollback / DLQ write: rejecting unparseable envelopes, size violations, non-fault URNs, URNs not derived from `parsedEnvelope.MessageTypes`, or fault-of-fault deliveries. When `GrpcAuthMode != None`: `GrpcSecurityOptions.ImplicitFaultPublishForConsumers = true` (default) allows validated fault publishes for authorized consumers (`AllowConsume` on that endpoint); setting it `false` enforces `BrokerAclOperation.Publish` ACLs (terminating the stream with `PermissionDenied` and clean SQL rollback with zero poison strike when denied).
10. **AC-10 (All 5 Lifecycle Observer Contracts & Wiring):** `IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, and `IPublishObserver` fire in exact `Pre` -> `Post` (success) or `Pre` -> `Fault` (failure) order across:
    - `ServiceBrokerClientHostedService` (`StartAsync`/`StopAsync`, including 0-endpoint send-only clients),
    - `MessageDispatcher` (`IReceiveObserver` once per broker delivery; `IConsumeObserver` once per consumer execution attempt including Tier 1 retries),
    - `OutgoingMessagePipeline` (single & batch `Send`/`Publish`, scheduled send/publish, `Request`, `Respond`, and `Fault<T>` publish), with `SendContext.DestinationEndpoint` populated for sends/requests.
11. **AC-11 (Registration, Dynamic Connection & Zero Circular DI):** Observers can be registered via `IServiceBrokerClientConfigurator.Add*Observer<TObserver>()` (`Singleton`, deduplicated via `TryAddEnumerable`), directly in `IServiceCollection` (`services.AddSingleton<I*Observer, ...>()`), or dynamically via `IBus.Connect*Observer(observer)` returning an idempotent, thread-safe `IDisposable`. Observers injecting `IBus` in their constructor resolve with **zero circular DI exceptions**.
12. **AC-12 (Observer Exception Isolation & Telemetry):** An exception thrown by any observer (including internal `TaskCanceledException`) is caught, secret-scrubbed, logged (`EventId 6004`), counted (`servicebroker.observers.errors` with bounded `servicebroker.observer.kind`), and NEVER breaks primary messaging or skips subsequent observers.
13. **AC-13 (`ServiceBroker.Net.Testing` Parity):** `InMemoryTestHarness` processes `DeliverySettlementRequest.FaultPublishes`, enabling `await harness.Published.AnyAsync<Fault<T>>()`, `await harness.Published.AnyAsync<Fault>()`, in-memory `IConsumer<Fault<T>>`/`IConsumer<Fault>`, and all 5 lifecycle observers (including `harness.Bus.Connect*Observer(...)`) with zero SQL/Docker.
14. **AC-14 (Architecture Guards):** `ArchitectureGuardTests` passes with zero regressions across all projects (zero new namespaces, zero DAG edge changes, zero `SqlClient`/`Grpc` leaks, zero `WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`, `RCS1060`/`IDE0130` clean).
15. **AC-15 (Documentation Completeness):** Root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, `docs/spec/08-reliability.md`, and `docs/operations-runbook.md` document `Fault<T>` publishing, ACL behavior, and all 5 observers with pure LF line endings and zero broken links.
16. **AC-16 (SQL Integration, Release Packaging & Parallel Dual Review):** `FaultEventsAndObserversSqlIntegrationTests` passes against real SQL Server Testcontainers; Release build + all 5 `.nupkg` packages pass validation with zero forbidden dependencies; parallel `dotnet-reviewer` & `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major).

---

## 3. Architectural Decisions & Trade-Offs (`D1` – `D8`)

### D1. Concrete `public sealed record Fault<TMessage> : Fault` (Not an Interface)
- **Decision:** Define non-generic `public record Fault` (`[MessageType("urn:message:servicebroker.net:fault:v1")]`) and derived `public sealed record Fault<TMessage> : Fault where TMessage : class` using `required` + `init` properties, instead of `interface IFault<out T>` + `FaultEnvelope<T>`.
- **Rationale:**
  1. `System.Text.Json` (and every third-party `IMessageSerializer`) deserializes concrete `Fault<TMessage>` directly without custom `JsonConverter`s or requiring subscribers to register a separate implementation type.
  2. `IConsumer<Fault>` works out-of-the-box as a catch-all alerting subscriber because `SystemTextJsonMessageSerializer` already sets `JsonUnmappedMemberHandling.Skip` (cleanly ignoring `"message"` when deserializing into base `Fault`).
  3. Eliminates a redundant type while keeping familiar MassTransit ergonomics (`IConsumer<Fault<SubmitOrder>>`, `harness.Published.AnyAsync<Fault<SubmitOrder>>()`).
  4. Polymorphic `IConsumer<Fault<IOrderEvent>>` is supported via a focused projection in `PolymorphicPayloadDeserializer` when concrete `OrderSubmitted` is registered in `MessageTypeRegistry`.
- **Trade-off:** C# records are invariant in `TMessage` (unlike `IFault<out T>`), so direct CLR variance `Fault<OrderSubmitted> -> Fault<IOrderEvent>` does not exist in user code; polymorphic consumers use `PolymorphicPayloadDeserializer` or catch-all `Fault`.

### D2. Deterministic, Collision-Free Fault URN Scheme (`urn:fault:{innerUrn}`)
- **Decision:** Format `Fault<TMessage>` URNs as `urn:fault:{innerUrn}` (e.g., `urn:fault:urn:message:orders:submit-order:v1`, `urn:fault:urn:acme:custom:v2`). If `FaultUrnPrefix.Length + innerUrn.Length > 256`, deterministically truncate the prefix and append `:{first32HexCharsOfSha256(innerUrn)}` so total length is always `<= 256` (`[sb].[Subscriptions].[MessageType]` is `NVARCHAR(256)`).
- **Rationale:**
  1. Injective (`f(u1) == f(u2) <=> u1 == u2`) across **both** default `urn:message:...` URNs and custom `[MessageType("urn:custom:...")]` URNs — zero collision risk.
  2. Matches existing `DefaultMessageTypeNameFormatter.ValidUrnRegex()` and `TryParseVersionFromUrn` (`:vN$`) with zero regex relaxation.
  3. Clean ACL glob patterns (`urn:fault:*`, `urn:fault:urn:message:orders:*`) and unambiguous `IsFaultUrn(string? urn)` detection (`urn.StartsWith("urn:fault:", StringComparison.Ordinal) || urn == Fault.MessageTypeUrn`).
  4. `MessageTypeRegistry.Register(typeof(Fault<TInner>))` formats `TInner` via the configured `IMessageTypeNameFormatter` first and derives `FormatFaultUrn(...)`, preserving full compatibility with custom formatters while automatically building the polymorphic fault URN hierarchy `[urn:fault:<concrete>, urn:fault:<base1>, ..., urn:message:servicebroker.net:fault:v1]`.
  5. Explicit `[MessageType("urn:fault:...")]` on non-`Fault` types is rejected at registration time to prevent URN spoofing.

### D3. Atomic DLQ + `Fault<T>` Commit via `DeliveryNack.fault_publishes = 11` & Two-Layer ACL Security
- **Decision:** Add `repeated OutgoingMessage fault_publishes = 11;` to `DeliveryNack` in `broker.proto` and execute `_dispatcher.PublishOnTransactionAsync(...)` inside `MessageSettlementProcessor.ProcessDeadLetterAsync` on the **exact same SQL `RECEIVE` transaction** as `_deadLetterRouter.SendToDeadLetterAsync(...)`.
- **Security (Defense-in-Depth):**
  - **Layer 1 (Always Enforced, Pre-Savepoint):** Every item in `nack.FaultPublishes` is validated BEFORE savepoint rollback / DLQ write:
    1. Aggregate size `<= MaxBatchPayloadBytes` and item size `<= MaxMessageSizeBytes`.
    2. `parsedEnvelope` MUST be non-null and MUST NOT itself be a fault (`!IsFaultEnvelope(parsedEnvelope)`).
    3. Every item MUST deserialize to a valid `MessageEnvelope` with `sb-message-kind == "fault"`, `IsFaultUrn(envelope.MessageType) == true`, and **every URN** in `effectiveTypes` (proto `MessageTypes` union `envelope.MessageTypes`) MUST belong to the **exact derived fault URN set of `parsedEnvelope`**: `{ FormatFaultUrn(u) | u in parsedEnvelope.MessageTypes } ∪ { Fault.MessageTypeUrn }`.
  - **Layer 2 (Feature #04 ACL Integration):** Add `bool ImplicitFaultPublishForConsumers { get; set; } = true;` on `GrpcSecurityOptions` (mirroring `ImplicitRegisterEndpointForConsumers = true`), exposed cleanly through `IBrokerAuthorizer.AuthorizeFaultPublish(BrokerPrincipal principal, string endpointName, IReadOnlyList<string> faultMessageTypes)` (and `IEndpointAclEvaluator` / `EndpointAclEvaluator`) so `MessageSettlementProcessor` stays decoupled from `IOptions<GrpcSecurityOptions>`:
    - When `ImplicitFaultPublishForConsumers == true`: evaluates `AllowConsume` on `endpointName` (safe because Layer 1 binds every URN strictly to `parsedEnvelope`).
    - When `ImplicitFaultPublishForConsumers == false`: enforces explicit `BrokerAclOperation.Publish` ACLs on every URN in `faultMessageTypes` (terminating the stream with `PermissionDenied` and clean SQL rollback with `suppressPoisonRecording = true`, zero poison strike).

### D4. Redaction Policy (`IncludeStackTraceInDeadLetters` vs `IncludeExceptionDetailsInFaults`)
- **Decision:** `FaultExceptionInfo.StackTrace` is `null` by default and populated ONLY when `ServiceBrokerClientOptions.IncludeStackTraceInDeadLetters == true` (scrubbed via `SensitiveDataRedactor.ScrubSecrets`). `FaultExceptionInfo.Message` is always scrubbed via `SensitiveDataRedactor.ScrubSecrets` and truncated to `2048` chars. Exception chains (`InnerException` and `AggregateException.InnerExceptions`) are flattened up to depth `16`. `IncludeExceptionDetailsInFaults` remains scoped strictly to Request/Response RPC replies (`RequestFaultPayload`).

### D5. 5-Layer `Fault<Fault<T>>` Loop Prevention
- **Decision:** Prevent infinite fault storms at 5 independent layers:
  1. `DefaultMessageTypeNameFormatter` & `MessageTypeRegistry` reject `Fault<Fault>` and `Fault<Fault<T>>` at startup.
  2. `FaultEventFactory` checks CLR type (`typeof(Fault).IsAssignableFrom(payloadType)`).
  3. `FaultEventFactory` checks wire URNs (`DefaultMessageTypeNameFormatter.IsFaultUrn` on `envelope.MessageType` and `envelope.MessageTypes`).
  4. `FaultEventFactory` checks wire header (`sb-message-kind == "fault"`).
  5. `MessageSettlementProcessor` rejects any `nack.FaultPublishes` when `parsedEnvelope` is itself a fault envelope.

### D6. `PublishFaults` Precedence (`Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`)
- **Decision:**
  - `ServiceBrokerClientOptions.PublishFaults` (`bool`, default `false`).
  - `IReceiveEndpointConfigurator.PublishFaults` (`bool?`, default `null` = inherit global) tracked via `ExplicitPropertyFlags.PublishFaults` on `ReceiveEndpointConfigurator`.
  - `IConsumerDefinition.PublishFaults` (`bool?`) and `ConsumerDefinition<TConsumer>.PublishFaults` (`bool? { get; protected set; }`).
  - Compiled `ClientEndpointRegistration.PublishFaults = ep.PublishFaults ?? options.PublishFaults`.

### D7. Lifecycle Observer Hub: Singleton Lifetime, Zero Circular DI, Lock-Free Hot Path, Full Isolation
- **Decision:**
  - All 5 observer types are **`Singleton`** (scoped middleware remains `IConsumeFilter`/`ISendFilter`/`IPublishFilter`).
  - Split dynamic registration into **`BrokerObserverRegistry`** (zero DI observer constructor dependencies; injected into `ClientBus` for `Connect*Observer`) and dispatch into **`BrokerObserverHub`** (resolves DI `IEnumerable<I*Observer>` lazily once from root `IServiceProvider` and caches immutable `T[]` snapshots alongside dynamic observers). This **eliminates circular DI** when a user observer injects `IBus` in its constructor.
  - Hot-path dispatch uses `Volatile.Read(ref _snapshot)` (`if (snapshot.Length == 0) return Task.CompletedTask;` — zero allocations when unused).
  - Every observer callback is wrapped in per-observer `try / catch (Exception ex) when (ex is not OutOfMemoryException)`, scrubbing secrets, logging `EventId 6004`, and incrementing `servicebroker.observers.errors` (`servicebroker.observer.kind`).
  - Default no-op interface implementations (`=> Task.CompletedTask;`) let users implement only the hooks they need.

### D8. Full `ServiceBroker.Net.Testing` (`ITestHarness`) Parity
- **Decision:** Update `InMemoryBrokerState.ProcessNack` (`DeadLetter` branch) to validate sizes/URNs and enqueue `settlement.FaultPublishes` via `EnqueuePublishedMessage(..., fromConsumerAck: false)`. Because `ITestHarness` runs the real `Client` pipeline, all 5 observers, `harness.Published.AnyAsync<Fault<T>>()`, `harness.Published.AnyAsync<Fault>()`, and in-memory `IConsumer<Fault<T>>` / `IConsumer<Fault>` work seamlessly with zero SQL/Docker.

---

## 4. Configuration & Usage Example

```csharp
// Client registration (ServiceBroker.Net.Client)
builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseGrpc("https://localhost:5001");

    // Global opt-in (default: false); override per ConsumerDefinition<T> or ReceiveEndpoint
    bus.ConfigureClient(options =>
    {
        options.PublishFaults = true;
        options.IncludeStackTraceInDeadLetters = false;
    });

    // Singleton DI-registered lifecycle observers (deduplicated via TryAddEnumerable)
    bus.AddBusObserver<TelemetryBusObserver>();
    bus.AddReceiveObserver<TelemetryReceiveObserver>();
    bus.AddConsumeObserver<TelemetryConsumeObserver>();
    bus.AddSendObserver<TelemetrySendObserver>();
    bus.AddPublishObserver<TelemetryPublishObserver>();

    bus.ReceiveEndpoint("orders", ep =>
    {
        ep.PublishFaults = true;
        ep.AddConsumer<SubmitOrderConsumer>();
    });

    bus.ReceiveEndpoint("fault-alerts", ep =>
    {
        ep.AddConsumer<SubmitOrderFaultConsumer>(); // IConsumer<Fault<SubmitOrder>>
        ep.AddConsumer<CatchAllFaultConsumer>();    // IConsumer<Fault>
    });
});

// Dynamic runtime observer subscription (thread-safe, idempotent IDisposable)
using IDisposable sub = bus.ConnectConsumeObserver(new DiagnosticConsumeObserver());
```

```json
{
  "ServiceBroker": {
    "Security": {
      "Grpc": {
        "ImplicitFaultPublishForConsumers": true
      }
    }
  }
}
```

---

## 5. Public Contracts, Protobuf, DI Lifetimes, Event IDs & Metrics

### `protos/servicebroker/v1/broker.proto`
```protobuf
message DeliveryNack {
  string delivery_id = 1;
  NackAction action = 2;
  int32 delay_seconds = 3;
  int32 dead_letter_reason = 4;
  string exception_type = 5;
  string fault_message = 6;
  string stack_trace = 7;
  int32 retry_attempts = 8;
  string client_host_name = 9;
  string fault_error_code = 10;
  repeated OutgoingMessage fault_publishes = 11; // Atomic Fault<T> event(s) committed in same SQL tx as DLQ
}
```

### `ServiceBroker.Net.Abstractions` Public Contracts
- `FaultExceptionInfo(string ExceptionType, string Message, string? StackTrace = null, string? Source = null)`
- `FaultHostInfo(string MachineName, string ApplicationName, string ClientInstanceId, string EndpointName)`
- `[MessageType(MessageTypeUrn)] public record Fault` (`MessageTypeUrn = "urn:message:servicebroker.net:fault:v1"`)
- `public sealed record Fault<TMessage> : Fault where TMessage : class` (`public required TMessage Message { get; init; }`)
- `public sealed record ReceiveContext` (`EndpointName`, `BrokerInfo`, `Body`, `Envelope`, `ExpectsResponse`, `ReceivedAt`, `Elapsed`, `CancellationToken`)
- `IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver` (all methods return `Task`, default `=> Task.CompletedTask;`)
- `IBus`: `ConnectBusObserver`, `ConnectReceiveObserver`, `ConnectConsumeObserver`, `ConnectSendObserver`, `ConnectPublishObserver` (returning `IDisposable`; added in Wave 2)
- `SendContext.DestinationEndpoint` (`string?`)
- `DefaultMessageTypeNameFormatter`: `FaultUrnPrefix = "urn:fault:"`, `FormatFaultUrn(string)`, `IsFaultUrn(string?)`, `IsFaultMessageType(Type)`
- `ServiceBrokerDiagnostics`: `Tags.ServiceBrokerObserverKind = "servicebroker.observer.kind"`, `ObserverKinds` (`Bus`, `Receive`, `Consume`, `Send`, `Publish`)
- `ServiceBrokerMetrics`: `servicebroker.faults.published` (`RecordFaultPublished`), `servicebroker.observers.errors` (`RecordObserverError`)

### `ServiceBroker.Net.Client` & `ServiceBroker.Net.Service` Public Additions
- `ServiceBrokerClientOptions.PublishFaults` (`bool`, default `false`)
- `IReceiveEndpointConfigurator.PublishFaults` (`bool?`, default `null`)
- `IConsumerDefinition.PublishFaults` (`bool?`) & `ConsumerDefinition<TConsumer>.PublishFaults` (`bool? { get; protected set; }`)
- `IServiceBrokerClientConfigurator`: `AddBusObserver<TObserver>()`, `AddReceiveObserver<TObserver>()`, `AddConsumeObserver<TObserver>()`, `AddSendObserver<TObserver>()`, `AddPublishObserver<TObserver>()`
- `GrpcSecurityOptions.ImplicitFaultPublishForConsumers` (`bool`, default `true`)
- `IBrokerAuthorizer.AuthorizeFaultPublish(BrokerPrincipal principal, string endpointName, IReadOnlyList<string> faultMessageTypes)` (internal)

### DI Lifetimes, Event IDs & Namespace DAG
- **DI Lifetimes:** `BrokerObserverRegistry` (`Singleton`), `BrokerObserverHub` (`Singleton`), `FaultEventFactory` (`Singleton`), all `I*Observer` (`Singleton` via `TryAddEnumerable`).
- **Client Event IDs (`ClientLogEventIds`):** `FaultEventPublished = 6001` (`Information`), `FaultEventBuildFailed = 6002` (`Warning`), `FaultOfFaultSuppressed = 6003` (`Debug`), `ObserverCallbackFaulted = 6004` (`Warning`).
- **Service Event IDs (`ServiceBrokerLogEventIds`):** `FaultEventPublished = 3004` (`Information`), `FaultPublishValidationRejected = 3005` (`Warning`).
- **Namespace DAG:** Zero new namespaces; zero DAG edge changes in `ArchitectureGuardTests`.

---

## 6. Execution Rules, 6-Wave Plan & Risk Matrix

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–5 execute sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (plus `dotnet pack` in Wave 1, markdown/LF checks in Wave 4, and SQL integration tests in Wave 5).
3. **Final Gate & Parallel Dual Review (Wave 6):** Release build + all-5 `.nupkg` validation audit, Release unit + SQL integration tests, parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure. (No browser E2E step — WebUI is untouched.)
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-abstractions-fault-contracts-and-observers.md`](./wave-1-abstractions-fault-contracts-and-observers.md) | `dotnet-implementer` (sequential) | `Fault`, `Fault<TMessage>`, `FaultExceptionInfo`, `FaultHostInfo`, `ReceiveContext`, 5 observer interfaces, `SendContext.DestinationEndpoint`, `urn:fault:` formatter/registry, OTel metrics, Wave 1 unit tests. | Format + Build + Pack (`Abstractions`) + Unit |
| **Wave 2** | [`wave-2-client-lifecycle-observers.md`](./wave-2-client-lifecycle-observers.md) | `dotnet-implementer` (sequential) | `IBus.Connect*Observer`, `BrokerObserverRegistry`, `BrokerObserverHub`, `ClientLogEventIds` `6001`–`6004`, `Add*Observer<T>()`, wiring in HostedService/Dispatcher/OutgoingMessagePipeline, Wave 2 unit tests. | Format + Build + Unit |
| **Wave 3** | [`wave-3-fault-publishing-client-service-and-testing.md`](./wave-3-fault-publishing-client-service-and-testing.md) | `dotnet-implementer` (sequential) | `broker.proto` `fault_publishes = 11`, `PublishFaults` config precedence, `FaultEventFactory`, polymorphic `Fault<TBase>`, `MessageSettlementProcessor` validation + `AuthorizeFaultPublish` + atomic tx commit, `InMemoryBrokerState` parity, Wave 3 unit tests. | Format + Build + Unit |
| **Wave 4** | [`wave-4-documentation-and-readme-updates.md`](./wave-4-documentation-and-readme-updates.md) | `dotnet-implementer` (sequential) | Update root `README.md`, `Abstractions/README.md`, `Client/README.md`, `Testing/README.md`, `docs/spec/08-reliability.md`, and `docs/operations-runbook.md` (pure LF). | LF/BOM/Link check + Format + Build |
| **Wave 5** | [`wave-5-sql-integration-tests-and-architecture-guards.md`](./wave-5-sql-integration-tests-and-architecture-guards.md) | `dotnet-implementer` (sequential) | Real SQL Server Testcontainers `FaultEventsAndObserversSqlIntegrationTests` (6 scenarios incl. atomic rollback, ACL allow/deny, fault-of-fault suppression, observers) + `ArchitectureGuardTests`. | Format + Build + Unit + SQL Integration |
| **Wave 6** | [`wave-6-release-gate-packaging-audit-and-dual-review.md`](./wave-6-release-gate-packaging-audit-and-dual-review.md) | Gate + Dual Reviewers (read-only) | Release gate + all-5 `.nupkg` audit, Release unit + SQL integration tests, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (max 3 fix rounds), status closure. | Full Release Gate + Dual `PASS` |

### Key Risks & Mitigations
| Risk | Mitigation |
| :--- | :--- |
| Circular DI when user observer injects `IBus` | Split `BrokerObserverRegistry` (zero observer constructor deps, injected into `ClientBus`) from lazy `BrokerObserverHub`. |
| Oversized `Fault<T>` (>4 MiB) poison-looping DLQ | `FaultEventFactory` catches `MessageTooLargeException`/`MessageSerializationException`, fires `IPublishObserver.PublishFaultAsync`, logs `EventId 6002`, and falls back to DLQ-only `DeliveryNack`. |
| Malicious client spoofing non-fault URNs in `DeliveryNack.fault_publishes` | Layer 1 validates exact derived fault URN set against `parsedEnvelope` before savepoint rollback; Layer 2 enforces `AuthorizeFaultPublish`. |
| Infinite `Fault<Fault<T>>` storm | 5 independent suppression layers (formatter/registry, CLR type, wire URN, `sb-message-kind="fault"` header, server-side `parsedEnvelope` check). |
| Throwing observer breaking messaging pipeline | Every callback isolated via `try/catch (Exception ex) when (ex is not OutOfMemoryException)`, scrubbed, logged (`EventId 6004`), and counted (`servicebroker.observers.errors`). |
| `ConsumerDefinition<T>` vs explicit `ReceiveEndpoint` merge clobbering `PublishFaults` | Track via `ExplicitPropertyFlags.PublishFaults` on `ReceiveEndpointConfigurator`. |
| Batch `SendBatchAsync` / `PublishBatchAsync` partial failure | Fire `Pre*` per item; on transport failure fire `SendFault`/`PublishFault` for all prepared items; empty batches fire zero callbacks. |
