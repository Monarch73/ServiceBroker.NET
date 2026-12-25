# Wave 1 — Abstractions DTOs, Scan Options, Error-Routing Validation & Filter Engine

## Goal

Add the additive `ServiceBroker.Net.Abstractions` protocol header and selective DLQ / error-routing DTO properties, add bounded scan options and validation to `ManagementOptions`, add `DeadLetterEndpoint` configuration with shared cycle/target validation (`DeadLetterRoutingValidator`), implement the pure `DeadLetterEntryFilter` engine, and verify everything with deterministic unit tests.

---

## Files to Create (5)

### 1. `src/ServiceBroker.Net.Abstractions/Management/DeadLetterQueueEntryKey.cs`
Identifies an individual DLQ queue entry even when `OriginalEnvelope == null` (corrupt/unparseable messages):
```csharp
namespace ServiceBroker.Net.Management;

/// <summary>
/// Composite Service Broker queue key identifying a specific dead-letter entry,
/// including corrupt/unparseable entries that have no canonical <c>MessageId</c>.
/// </summary>
/// <param name="ConversationHandle">SQL Server Service Broker conversation handle.</param>
/// <param name="MessageSequenceNumber">SQL Server Service Broker message sequence number.</param>
public sealed record DeadLetterQueueEntryKey(
    Guid ConversationHandle,
    long MessageSequenceNumber);
```

### 2. `src/ServiceBroker.Net.Service/Configuration/DeadLetterRoutingValidator.cs`
Shared DRY validator in `Configuration` (depends only on `Infrastructure`, keeping `ArchitectureGuardTests`'s acyclic DAG untouched):
- Extracts endpoint slug from either a plain slug or a full `//.../services/{slug}` route key without referencing `Topology`.
- `ValidateTransportOptions(SqlServerTransportOptions options)` checks:
  - Every configured `DeadLetterEndpoint` (on `Endpoints` or `EndpointRoutes`) passes `SqlIdentifierValidator.ValidateEndpointName`.
  - If both `Endpoints` and `EndpointRoutes` define a non-null `DeadLetterEndpoint` for the same endpoint slug and they differ (case-insensitively), fail validation with a clear conflict message.
  - Every target `DeadLetterEndpoint` exists in `options.Endpoints` (case-insensitive) so `AutoCreate`, `ValidateOnly`, and `TopologyScriptGenerator` always provision/validate `[sb].[q_{target}_dlq]`.
  - Source endpoints configured only in `EndpointRoutes` are allowed at startup (supporting dynamically registered client endpoints) provided their target exists in `Endpoints`.
  - 3-color DFS detects self-loops (`A -> A`) and multi-hop cycles (`A -> B -> A`, `A -> B -> C -> B`) across the union of `Endpoints` and `EndpointRoutes`.
- `ValidateTopologyEndpoints(IReadOnlyList<EndpointTopologyDefinition> endpoints)` reuses the same slug/existence/cycle check during `TopologyModel.Build`.

### 3. `src/ServiceBroker.Net.Service/Management/DeadLetterPeekQuery.cs`
```csharp
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Optional filter criteria applied to <c>GET /api/v1/endpoints/{name}/dlq</c>.
/// All supplied fields are combined with logical <c>AND</c>.
/// </summary>
public sealed record DeadLetterPeekQuery(
    string? MessageType = null,
    DeadLetterReason? Reason = null,
    DateTimeOffset? OlderThanUtc = null,
    DateTimeOffset? NewerThanUtc = null,
    string? OriginalEndpoint = null);
```

### 4. `src/ServiceBroker.Net.Service/Management/DeadLetterEntryFilter.cs`
Pure, allocation-light, deterministic matcher:
- Factory methods validating all inputs (throwing `ManagementOperationValidationException` -> `400 Bad Request`):
  - `CreateForPeek(DeadLetterPeekQuery? query)`
  - `CreateForReplay(DeadLetterReplayRequest request)`
  - `CreateForPurge(DeadLetterPurgeRequest request)`
- Validation rules:
  - Reject `Guid.Empty` in `MessageIds`.
  - Reject `ConversationHandle == Guid.Empty` or `MessageSequenceNumber < 0` in `QueueEntryKeys`.
  - Reject undefined `DeadLetterReason` values (`!Enum.IsDefined`).
  - Reject `NewerThanUtc > OlderThanUtc`.
  - Trim and validate non-null `OriginalEndpoint` via `SqlIdentifierValidator.ValidateEndpointName`.
  - Trim non-whitespace `MessageType`.
- Properties: `HasAnyFilter`, `HasExactQueueKeySelection`, `RemainingExactQueueKeyCount` (or helper to stop early when all unique `QueueEntryKeys` are found).
- Matching methods (`MatchesPeek`, `MatchesReplay`, `MatchesPurge`):
  - Logical `AND` across all specified criteria (`MessageType`, `Reason`, `OlderThanUtc`, `NewerThanUtc`, `OriginalEndpoint`).
  - `MessageType`: trimmed case-insensitive exact URN match against `OriginalEnvelope.MessageType` or any entry in `OriginalEnvelope.MessageTypes`. Corrupt entries (`OriginalEnvelope == null`) never match `MessageType`.
  - `Reason`: raw non-JSON entries match `Reason == DeadLetterReason.DeserializationFailed`.
  - `OlderThanUtc`: inclusive `DeadLetteredAt <= OlderThanUtc`; `NewerThanUtc`: inclusive `DeadLetteredAt >= NewerThanUtc`. Raw non-JSON entries (no canonical `DeadLetteredAt`) do not match timestamp filters; canonical `DeserializationFailed` envelopes DO have a real `DeadLetteredAt` and evaluate normally.
  - `OriginalEndpoint`: case-insensitive match against `DeadLetterEnvelope.OriginalEndpoint` (fallback: the DLQ's own endpoint for raw non-JSON entries).
  - Explicit selection on Purge: when both `MessageIds` and `QueueEntryKeys` are non-empty, they combine with **OR** as the selection predicate, which is then **AND**-ed with all other filters.

### 5. `src/ServiceBroker.Net.Tests/Unit/SelectiveDlqFilterAndRoutingValidationUnitTests.cs`
Unit test suite covering:
- All `DeadLetterEntryFilter` combinations (`AND` across `MessageIds`, `QueueEntryKeys` union, `MessageType` primary + polymorphic `MessageTypes` case-insensitive, `Reason`, `OlderThanUtc`/`NewerThanUtc` inclusive boundaries, `OriginalEndpoint`).
- Corrupt raw non-JSON and canonical `DeserializationFailed` (`OriginalEnvelope == null`) matching rules across Peek, Replay, and Purge.
- Validation failures (`NewerThanUtc > OlderThanUtc`, undefined `DeadLetterReason`, invalid `OriginalEndpoint`, `Guid.Empty`, negative sequence number).
- `DeadLetterRoutingValidator` / `SqlServerTransportOptionsValidator` / `TopologyModel.Build`: valid single-hop & 2-hop non-cyclic chains, dynamic route source pointing to pre-configured target, conflict between `Endpoints` & `EndpointRoutes`, invalid target slug, missing target endpoint, self-loop (`A -> A`), 2-node cycle (`A -> B -> A`), 3-node cycle (`A -> B -> C -> B`).
- `ManagementOptionsValidator` scan bounds (`MaxDeadLetterScanCount >= 1`, `MaxDeadLetterScanBytes >= 1`).
- JSON round-trip of `DeadLetterReplayRequest` / `DeadLetterPurgeRequest` with string & numeric `DeadLetterReason`.

---

## Files to Modify (16)

1. [`src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs`](../../../src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs)
   - Add `public const string DeadLetterReplayCount = "sb-dlq-replay-count";` with XML doc.
2. [`src/ServiceBroker.Net.Abstractions/Management/DeadLetterPeekResponse.cs`](../../../src/ServiceBroker.Net.Abstractions/Management/DeadLetterPeekResponse.cs)
   - Add `int ScannedCount = 0, bool HasMore = false`.
3. [`src/ServiceBroker.Net.Abstractions/Management/DeadLetterReplayRequest.cs`](../../../src/ServiceBroker.Net.Abstractions/Management/DeadLetterReplayRequest.cs)
   - Add `string? MessageType = null`, `[property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason? Reason = null`, `DateTimeOffset? OlderThanUtc = null`, `DateTimeOffset? NewerThanUtc = null`, `string? TargetEndpoint = null`, `string? OriginalEndpoint = null`.
4. [`src/ServiceBroker.Net.Abstractions/Management/DeadLetterReplayResponse.cs`](../../../src/ServiceBroker.Net.Abstractions/Management/DeadLetterReplayResponse.cs)
   - Add `int ScannedCount = 0, int SkippedCount = 0, string? TargetEndpoint = null`.
5. [`src/ServiceBroker.Net.Abstractions/Management/DeadLetterPurgeRequest.cs`](../../../src/ServiceBroker.Net.Abstractions/Management/DeadLetterPurgeRequest.cs)
   - Add `IReadOnlyList<Guid>? MessageIds = null`, `string? MessageType = null`, `[property: JsonConverter(typeof(JsonStringEnumConverter<DeadLetterReason>))] DeadLetterReason? Reason = null`, `DateTimeOffset? OlderThanUtc = null`, `DateTimeOffset? NewerThanUtc = null`, `string? OriginalEndpoint = null`, `IReadOnlyList<DeadLetterQueueEntryKey>? QueueEntryKeys = null`.
6. [`src/ServiceBroker.Net.Abstractions/Management/DeadLetterPurgeResponse.cs`](../../../src/ServiceBroker.Net.Abstractions/Management/DeadLetterPurgeResponse.cs)
   - Add `int ScannedCount = 0, int SkippedCount = 0`.
7. [`src/ServiceBroker.Net.Abstractions/Management/EndpointDiagnosticsDto.cs`](../../../src/ServiceBroker.Net.Abstractions/Management/EndpointDiagnosticsDto.cs)
   - Add `string? DeadLetterEndpoint = null`.
8. [`src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs)
   - Add `MaxDeadLetterScanCount = 5_000` and `DefaultMaxDeadLetterScanBytes = 64L * 1024 * 1024`.
9. [`src/ServiceBroker.Net.Service/Configuration/ManagementOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ManagementOptions.cs)
   - Add `int MaxDeadLetterScanCount { get; set; } = ServiceBrokerServiceDefaults.MaxDeadLetterScanCount;` and `long MaxDeadLetterScanBytes { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxDeadLetterScanBytes;`.
10. [`src/ServiceBroker.Net.Service/Configuration/ManagementOptionsValidator.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ManagementOptionsValidator.cs)
    - Validate `MaxDeadLetterScanCount >= 1` and `MaxDeadLetterScanBytes >= 1`.
11. [`src/ServiceBroker.Net.Service/Configuration/EndpointTopologyDefinition.cs`](../../../src/ServiceBroker.Net.Service/Configuration/EndpointTopologyDefinition.cs)
    - Add optional `string? DeadLetterEndpoint = null`.
12. [`src/ServiceBroker.Net.Service/Configuration/EndpointRoutingOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/EndpointRoutingOptions.cs)
    - Add `public string? DeadLetterEndpoint { get; set; }`.
13. [`src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs)
    - In `ToTopologyOptions(...)`, merge `EndpointRoutes[name].DeadLetterEndpoint` when an `EndpointTopologyDefinition` leaves `DeadLetterEndpoint == null`.
14. [`src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptionsValidator.cs`](../../../src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptionsValidator.cs)
    - Invoke `DeadLetterRoutingValidator.ValidateTransportOptions(options)`.
15. [`src/ServiceBroker.Net.Service/Topology/EndpointTopologyModel.cs`](../../../src/ServiceBroker.Net.Service/Topology/EndpointTopologyModel.cs)
    - Add optional `string? DeadLetterEndpoint = null`.
16. [`src/ServiceBroker.Net.Service/Topology/TopologyModel.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyModel.cs)
    - Propagate `DeadLetterEndpoint` when building `EndpointTopologyModel` and call `DeadLetterRoutingValidator.ValidateTopologyEndpoints(...)` inside `TopologyModel.Build`.

---

## Deterministic Gate (Wave 1)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --configuration Release --no-restore -o artifacts/pack-check-w1` (then delete `artifacts/pack-check-w1`)
5. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
