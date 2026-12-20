# Wave 1 — Project Scaffold & In-Memory Transport Core

## Goal

Create the packable `ServiceBroker.Net.Testing` project and implement the faithful, thread-safe in-memory `IBrokerGrpcTransport` implementation under `ServiceBroker.Net.Testing.Transport`.

---

## Project & Solution Changes

1. **`src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj` (new):**
   - `<PackageId>ServiceBroker.Net.Testing</PackageId>`
   - `<Description>Zero-Docker in-memory test harness (ITestHarness) for testing ServiceBroker.Net.Client consumers, publishers, and request clients.</Description>`
   - `<IsPackable>true</IsPackable>`
   - `<EnablePackageValidation>true</EnablePackageValidation>`
   - `<GenerateDocumentationFile>true</GenerateDocumentationFile>`
   - `<PackageReadmeFile>README.md</PackageReadmeFile>`
   - Include `<None Include="README.md" Pack="true" PackagePath="\" />` (create a minimal placeholder `README.md` in Wave 1 if needed so build/pack never warns; Wave 3 fills it out fully).
   - ProjectReferences:
     - `..\ServiceBroker.Net.Abstractions\ServiceBroker.Net.Abstractions.csproj`
     - `..\ServiceBroker.Net.Client\ServiceBroker.Net.Client.csproj`
   - PackageReferences (all already centrally managed in `Directory.Packages.props` — do NOT add new packages):
     - `Microsoft.Extensions.DependencyInjection.Abstractions`
     - `Microsoft.Extensions.Hosting.Abstractions`
     - `Microsoft.Extensions.Logging.Abstractions`
     - `MinVer` (`PrivateAssets="All"`)
   - `<InternalsVisibleTo Include="ServiceBroker.Net.Tests" />`
2. **`src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj` (edit):**
   - Add `<InternalsVisibleTo Include="ServiceBroker.Net.Testing" />` (leave all existing lines and CRLF/LF convention clean).
3. **`ServiceBroker.Net.slnx` (edit):**
   - Add `<Project Path="src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj" />`.
4. **`src/ServiceBroker.Net.Tests/ServiceBroker.Net.Tests.csproj` (edit):**
   - Add `<ProjectReference Include="..\ServiceBroker.Net.Testing\ServiceBroker.Net.Testing.csproj" />`.

---

## Source Files to Create (1 top-level type per file, file-scoped namespace)

### Public (`ServiceBroker.Net.Testing`)
- **`TestHarnessOptions.cs`:**
  - `TimeSpan TestTimeout { get; set; } = TimeSpan.FromSeconds(5);`
  - `TimeSpan TestInactivityTimeout { get; set; } = TimeSpan.FromMilliseconds(500);`
  - `bool EnforceMaxMessageSize { get; set; } = true;`
  - `bool SimulatePoisonGuard { get; set; } = true;`
  - `int DefaultPoisonRollbackThreshold { get; set; } = 3;`
  - `TimeSpan DeliveryLeaseDuration { get; set; } = TimeSpan.FromSeconds(30);`
  - `TimeProvider? TimeProvider { get; set; }` (optional override; falls back to DI `TimeProvider` or `TimeProvider.System`).

### Internal (`ServiceBroker.Net.Testing.Transport`)
- **`InMemoryQueuedDelivery.cs`:** Immutable/stateful record/class holding `DeliveryId`, `EnvelopeJsonUtf8`, `PartitionKey`, `ConversationGroupId`, `ConversationHandle`, `MessageSequenceNumber`, `ServiceName`, `ContractName`, `RedeliveryAttempt`, `ExpectsResponse`, `PendingRequest`, `AbandonCount`, and `LeaseExpiresAt`.
- **`InMemoryPendingRequest.cs`:** Tracks `RequestMessageId`, `TaskCompletionSource<BrokerRequestTransportResponse>`, and request metadata.
- **`InMemoryDelayedRedeliveryScheduler.cs`:** Schedules delayed re-enqueue callbacks using the harness `TimeProvider` (`TimeProvider.CreateTimer(...)` — zero polling!) and supports clean `IAsyncDisposable` teardown.
- **`InMemoryEndpointQueue.cs`:** Thread-safe per-endpoint queue implementing:
  - Strict FIFO per `PartitionKey` (at most 1 in-flight delivery per non-empty `PartitionKey`; messages without `PartitionKey` dispatch concurrently up to available credits).
  - Active `InMemoryConsumeStream` binding, credit accounting, and `TryDispatchAvailable()` wakeup.
  - `TrackInFlight` / `TryTakeInFlight` / `RequeueFrontOrBack` for settlement and abandon/rollback simulation.
- **`InMemoryConsumeStream.cs` (`IBrokerConsumeStream`):**
  - Channel-backed `ReadEventsAsync(CancellationToken)` yielding `ConsumeServerEvent` (`Delivery`, `LeaseExtended`, `ServerDraining`).
  - `GrantCreditsAsync`, `SendHeartbeatAsync` (extends lease on `TimeProvider` and pushes `LeaseExtended`), `SendSettlementAsync`, `SendDrainAsync` (stops new deliveries), `CompleteRequestsAsync` (closes event channel cleanly so `StopAsync` exits immediately), and `DisposeAsync`.
- **`InMemoryBrokerState.cs`:** Core broker engine coordinating:
  - Endpoint registration & URN subscription matching (case-insensitive intersection against `message.MessageTypes`).
  - `MaxMessageSizeBytes` (`MessageTooLargeException`) and `MaxBatchPayloadBytes` enforcement when `EnforceMaxMessageSize` is `true`.
  - Atomic `ACK` commit of `DownstreamSends` / `DownstreamPublishes` / `ResponseEnvelopeBytes` (failed attempts never commit buffered downstream messages).
  - `NACK` routing:
    - `RequestFault`: constructs canonical `RequestFaultPayload` envelope (`RequestFaultPayload.MessageTypeUrn`, `ServiceBrokerHeaders.MessageKind = Fault`) with `IsFault = true`.
    - `DelayedRedelivery`: parses envelope, increments `ServiceBrokerHeaders.RedeliveryCount`, increments `RedeliveryAttempt`, schedules via `InMemoryDelayedRedeliveryScheduler`.
    - `DeadLetter`: builds full `DeadLetterEnvelope` (`OriginalEnvelope` or `RawBodyBase64` on corrupt JSON, `FaultMetadata`, `DeadLetterReason`, `OriginalEndpoint`, `OriginalService`, `OriginalConversationHandle`, `OriginalMessageSequenceNumber`, `DeadLetteredAt = timeProvider.GetUtcNow()`).
    - `Discard`: drops cleanly without DLQ/Consumed recording.
  - Optional observation callback hooks (wired in Wave 2) for `Sent`, `Published`, `DeadLettered`, and fallback `Consumed`/`Faulted` observation.
  - `InjectRawEnvelopeAsync(string endpointName, ReadOnlyMemory<byte> rawEnvelopeJsonUtf8, ...)` and `SimulateDeliveryAbandonAsync(string deliveryId, ...)` with Tier 3 `PoisonMessageGuard` quarantine when `SimulatePoisonGuard` is `true` (default threshold from `endpoint.PoisonRollbackThreshold` or `TestHarnessOptions.DefaultPoisonRollbackThreshold`).
- **`InMemoryBrokerGrpcTransport.cs` (`IBrokerGrpcTransport`):** Thin adapter delegating every `IBrokerGrpcTransport` call to `InMemoryBrokerState`, validating timeouts on `RequestAsync` using the harness `TimeProvider` (throwing `RequestTimeoutException` on timeout).

---

## Wave 1 Gate

Run sequentially (try sandboxed first; retry with `BypassSandbox: true` keeping identical `toolSummary` if blocked):
1. `dotnet --version` (confirm `10.x`)
2. `dotnet restore`
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
5. `dotnet test --no-build --filter TestCategory=Unit`
