# Wave 1 — Protobuf, Abstractions, Client & Testing Parity

## Goal

Implement all Feature #10 wire-protocol, abstraction, client configuration/runtime, and in-memory testing harness components in isolation. `ServiceBroker.Net.Service` continues to compile cleanly against the additive Protobuf fields (`UnregisterEndpoint` uses the generated virtual base method returning `Unimplemented` until Wave 2 overrides it).

---

## 1. Wire Protocol (`protos/servicebroker/v1/broker.proto`)

Modify [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto):

1. In `service BrokerService`, add:
   ```protobuf
   // Graceful teardown of a temporary / per-instance fan-out endpoint
   rpc UnregisterEndpoint (UnregisterEndpointRequest) returns (UnregisterEndpointResponse);
   ```
2. In `message RegisterEndpointRequest`, append fields `10`–`12`:
   ```protobuf
   bool is_temporary = 10;
   int32 orphan_ttl_seconds = 11;
   bool enable_dead_letter_queue = 12;
   ```
3. In `message ConsumeStreamInit`, append field `6`:
   ```protobuf
   bool is_temporary = 6;
   ```
4. Add request/response messages:
   ```protobuf
   message UnregisterEndpointRequest {
     string client_instance_id = 1;
     string endpoint_name = 2;
   }

   message UnregisterEndpointResponse {
     bool unregistered = 1;
     bool deferred_drop = 2;
   }
   ```

---

## 2. `ServiceBroker.Net.Abstractions` (1 New, 3 Modified)

### New File
- **`src/ServiceBroker.Net.Abstractions/Exceptions/TemporaryEndpointLimitExceededException.cs`**
  - `public sealed class TemporaryEndpointLimitExceededException : ServiceBrokerException`
  - Properties: `string EndpointName { get; }`, `int MaxTemporaryEndpoints { get; }`.
  - Full XML docs and clean constructors matching existing exception classes in `ServiceBroker.Net.Exceptions`.

### Modified Files
- **`src/ServiceBroker.Net.Abstractions/Management/EndpointDiagnosticsDto.cs`**
  - Append optional trailing parameters (preserving positional compatibility for existing callers and tests):
    ```csharp
    public sealed record EndpointDiagnosticsDto(
        string EndpointName,
        string QueueName,
        string ServiceUri,
        string DeadLetterQueueName,
        string DeadLetterServiceUri,
        bool IsReceiveEnabled,
        bool IsFlaggedDisabled,
        long QueueDepth,
        long DeadLetterDepth,
        long ReceiveBatchCount,
        string? DeadLetterEndpoint = null,
        bool IsTemporary = false,
        DateTimeOffset? ExpiresAtUtc = null,
        string? OwnerInstanceId = null,
        bool HasDeadLetterQueue = true);
    ```
- **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs`**
  - Add `public const string TemporaryEndpointMetricLabel = "tmp:*";`.
  - Add `public static string GetMetricDestinationName(string endpointName, bool isTemporary)` returning `isTemporary ? TemporaryEndpointMetricLabel : endpointName`.
  - Add `Tags.ServiceBrokerTemporaryTeardownReason = "servicebroker.temporary.reason";`.
  - Add `TemporaryTeardownReasons` constants (`Unregistered = "unregistered"`, `Reaped = "reaped"`).
- **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs`**
  - Add bounded-cardinality instruments and helper methods:
    - `servicebroker.temporary_endpoints.active` (`UpDownCounter<long>`)
    - `servicebroker.temporary_endpoints.created` (`Counter<long>`)
    - `servicebroker.temporary_endpoints.removed` (`Counter<long>`, tag `servicebroker.temporary.reason`)
    - `servicebroker.temporary_endpoints.reap_deferred` (`Counter<long>`)

---

## 3. `ServiceBroker.Net.Client` (2 New, 15 Modified)

### New Files
1. **`src/ServiceBroker.Net.Client/Configuration/ITemporaryEndpointConfigurator.cs`**
   ```csharp
   namespace ServiceBroker.Net.Client.Configuration;

   /// <summary>
   /// Configures a temporary, per-instance fan-out receive endpoint.
   /// </summary>
   public interface ITemporaryEndpointConfigurator : IReceiveEndpointConfigurator
   {
       /// <summary>
       /// Lease duration after disconnect before the server may reap the orphaned endpoint.
       /// Defaults to 5 minutes.
       /// </summary>
       TimeSpan TtlAfterDisconnect { get; set; }

       /// <summary>
       /// Whether to provision a paired dead-letter queue for this temporary endpoint.
       /// Defaults to <see langword="false"/> for transient fan-out workloads.
       /// </summary>
       bool EnableDeadLetterQueue { get; set; }
   }
   ```
2. **`src/ServiceBroker.Net.Client/Configuration/TemporaryEndpointSlugGenerator.cs`**
   - `internal static class TemporaryEndpointSlugGenerator`
   - Deterministic SHA-256 algorithm:
     - `instanceHash12` = first 12 lowercase hex chars of `SHA256(clientInstanceId)` (48-bit entropy; stable across reconnects for the same client instance).
     - Sanitize raw prefix: `ToLowerInvariant()`, replace non-`[a-z0-9_-]` with `'-'`, collapse repeated `'-'`, trim leading/trailing `'-'`/`'_'`, strip redundant leading `"tmp-"`/`"tmp_"`, fallback `"ep"` if empty.
     - Max prefix budget: `64 - len("tmp-") - len("-") - 12 = 47` chars.
     - If `sanitized.Length <= 47`: `tmp-{sanitized}-{instanceHash12}`.
     - If `sanitized.Length > 47`: `prefixHash8 = SHA256(rawTrimmedLower)[0..8]`, `truncated = sanitized[..38].TrimEnd('-', '_')`, return `tmp-{truncated}-{prefixHash8}-{instanceHash12}` (`<= 64` chars, collision-free).
     - Resulting SQL queue `q_{slug}` is `<= 66` chars and optional DLQ `q_{slug}_dlq` is `<= 70` chars.

### Modified Files
- **`src/ServiceBroker.Net.Client/ServiceBrokerClientDefaults.cs`:**
  - `TemporaryEndpointPrefix = "tmp-"`, `DefaultTemporaryEndpointTtl = TimeSpan.FromMinutes(5)`, `MinTemporaryEndpointTtl = TimeSpan.FromSeconds(1)`, `MaxTemporaryEndpointTtl = TimeSpan.FromHours(24)`.
- **`src/ServiceBroker.Net.Client/Configuration/IServiceBrokerClientConfigurator.cs`:**
  - Add:
    - `IServiceBrokerClientConfigurator TemporaryEndpoint(string namePrefix, Action<ITemporaryEndpointConfigurator> configure);`
    - `IServiceBrokerClientConfigurator TemporaryEndpoint(Action<ITemporaryEndpointConfigurator> configure);` (uses `ServiceBrokerClientOptions.ApplicationName` as prefix).
- **`src/ServiceBroker.Net.Client/Configuration/ReceiveEndpointConfigurator.cs`:**
  - Implement `ITemporaryEndpointConfigurator`.
  - Track `IsTemporary`, `TtlAfterDisconnect`, and `EnableDeadLetterQueue`; preserve them in `Clone` and `ApplyExplicitOverridesTo` so `ConsumerDefinition<T>` overrides never clobber temporary flags or slug.
- **`src/ServiceBroker.Net.Client/Configuration/ClientEndpointRegistration.cs`:**
  - Add `bool IsTemporary = false`, `TimeSpan? OrphanTtl = null`, `bool EnableDeadLetterQueue = true`, and computed `string MetricEndpointName => ServiceBrokerDiagnostics.GetMetricDestinationName(EndpointName, IsTemporary);`.
- **`src/ServiceBroker.Net.Client/Configuration/ClientConfigurationValidator.cs`:**
  - Validate `TtlAfterDisconnect` falls within `[1s, 24h]` when `IsTemporary == true`.
  - Reject duplicate temporary endpoint prefixes on the same client with `ServiceBrokerConfigurationException`.
- **`src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs`:**
  - Store pending temporary endpoint declarations; defer slug materialization into `BuildSnapshot()` **after** `BuildAndValidateOptions()` has resolved `ApplicationName` and `ClientInstanceId` (so `TemporaryEndpoint(...)` works whether called before or after `UseBrokerService(...)`).
  - Ensure consumers bound inside `TemporaryEndpoint(...)` inherit Feature #05 `ConsumerDefinition<T>` defaults (concurrency, retry, resilience) and Feature #09 `PublishFaults` without `ConsumerDefinition<T>.EndpointName` clobbering the temporary slug or `ConfigureEndpoints()` creating duplicate durable queues.
- **`src/ServiceBroker.Net.Client/Resilience/ClientLogEventIds.cs`:**
  - Add `TemporaryEndpointUnregistered = 7001`, `TemporaryEndpointUnregisterFailed = 7002`, `TemporaryEndpointValidationRejected = 7003`.
- **`src/ServiceBroker.Net.Client/Resilience/EndpointResilienceRegistry.cs`** (plus `KillSwitchCoordinator.cs`, `CircuitBreakerGate.cs`, `EndpointRateLimiter.cs` as needed):
  - Pass `endpoint.MetricEndpointName` to all `ServiceBrokerMetrics` calls while keeping the real `endpoint.EndpointName` in structured logs.
- **`src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs`:**
  - Add `Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken);`.
- **`src/ServiceBroker.Net.Client/Transport/GrpcProtoMapper.cs`:**
  - Map `IsTemporary`, `OrphanTtlSeconds`, and `EnableDeadLetterQueue` on `RegisterEndpointRequest`.
  - Map `IsTemporary` on `ConsumeStreamInit`.
  - Add `ToUnregisterEndpointRequest(string clientInstanceId, string endpointName)`.
- **`src/ServiceBroker.Net.Client/Transport/GrpcRpcExceptionMapper.cs`:**
  - Map `StatusCode.ResourceExhausted` on temporary registration to `TemporaryEndpointLimitExceededException`.
- **`src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs`:**
  - Implement `UnregisterEndpointAsync`.
  - Map `StatusCode.FailedPrecondition` on temporary `RegisterEndpointAsync` to `ServiceBrokerConfigurationException` so `ValidateOnly` rejections fail fast.
- **`src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs`:**
  - Call best-effort `UnregisterEndpointAsync` for temporary endpoints during `FinalizeWorkersAsync` (strictly **after** `ConsumeStream` drains and closes) and `CleanupStartupFailureAsync`, logging `EventId 7001` (success) or `EventId 7002` (warning on error).
- **`src/ServiceBroker.Net.Client/Runtime/ConsumeStreamWorker.cs`:**
  - Log `EventId 7003` on fail-fast temporary registration `ServiceBrokerConfigurationException`; pass `endpoint.MetricEndpointName` to `AdjustActiveGrpcStreams`.
- **`src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs` & `DeliveryExecutionCoordinator.cs`:**
  - Pass `endpoint.MetricEndpointName` to all `ServiceBrokerMetrics` calls.

---

## 4. `ServiceBroker.Net.Testing` (5 Modified)

- **`src/ServiceBroker.Net.Testing/ITestHarness.cs`:** Add `bool HasRegisteredEndpoint(string endpointName);`.
- **`src/ServiceBroker.Net.Testing/Runtime/ServiceBrokerTestHarness.cs`:** Implement `HasRegisteredEndpoint(string endpointName)` delegating to `InMemoryBrokerState`.
- **`src/ServiceBroker.Net.Testing/Transport/InMemoryBrokerGrpcTransport.cs`:** Implement `UnregisterEndpointAsync` calling `InMemoryBrokerState`.
- **`src/ServiceBroker.Net.Testing/Transport/InMemoryBrokerState.cs` & `InMemoryEndpointQueue.cs`:**
  - Track `IsTemporary`, `OrphanTtl`, `EnableDeadLetterQueue`, `ExpiresAtUtc`, and `OwnerInstanceId`.
  - Remove endpoint and subscriptions cleanly on `UnregisterEndpointAsync`.
  - Schedule virtual-time orphan reaping via `TimeProvider.CreateTimer` when a temporary stream detaches without unregistering (plus lazy expiry check on publish/inspection).
  - When `EnableDeadLetterQueue == false`, suppress DLQ writes while preserving Feature #09 `PublishFaults` delivery.

---

## 5. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/TemporaryEndpointClientUnitTests.cs`** covering:
- `TemporaryEndpoint(namePrefix, ...)` and default-prefix `TemporaryEndpoint(...)` overloads, defaults (`TtlAfterDisconnect = 5m`, `EnableDeadLetterQueue = false`).
- Deferred slug generation regardless of `UseBrokerService(...)` call ordering.
- Slug sanitization (uppercase, punctuation, whitespace, empty fallback, redundant `tmp-` stripping) and SHA-256 truncation for `> 47`-char prefixes without collisions; queue `<= 66` chars and DLQ `<= 70` chars.
- Duplicate prefix rejection and out-of-range TTL rejection (`< 1s` or `> 24h`).
- `ConsumerDefinition<T>` inheritance without clobbering temporary slug or flags, and zero duplicate durable endpoints from `ConfigureEndpoints()`.
- `FailedPrecondition` -> `ServiceBrokerConfigurationException` and `ResourceExhausted` -> `TemporaryEndpointLimitExceededException` mapping.
- `ServiceBrokerDiagnostics.GetMetricDestinationName` returns `"tmp:*"` for temporary endpoints and the real name for durable endpoints.
- `ITestHarness` parity: fan-out across multiple temporary endpoints, `HasRegisteredEndpoint` true -> false after `StopAsync()`, virtual-time orphan reaping via `FakeTimeProvider`, and `EnableDeadLetterQueue = false` with `PublishFaults = true`.

---

## 6. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)` — note: subagents compile with `-m:1 -p:UseSharedCompilation=false --no-restore`; coordinator runs full gate).
4. `dotnet pack --no-build` on `Abstractions`, `Client`, and `Testing` (verify `<EnablePackageValidation>true</EnablePackageValidation>` passes).
5. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (all green).
