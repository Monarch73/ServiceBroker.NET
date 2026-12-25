# Wave 2 — Streaming Bounded DLQ Store, Custom Error Router & Selective Management Service

## Goal

Implement streaming, byte-bounded dead-letter queue peeking and `sys.services` target verification in `SqlDeadLetterQueueStore`, add custom `DeadLetterEndpoint` routing in `DeadLetterRouter` (`EventId 3003`), attach dynamic route config in `BrokerEngine`, surface `DeadLetterEndpoint` in topology/diagnostics services, and upgrade `DeadLetterManagementService` with pre-flight zero-match short-circuiting, single-transaction selective Replay/Purge (`SelectiveReceiveBatchSize = 64`), `sb-dlq-replay-count` incrementing, and full unit test coverage.

---

## Files to Create (2)

### 1. `src/ServiceBroker.Net.Service/Persistence/DeadLetterPeekBatch.cs`
```csharp
namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Result of a bounded, streaming non-destructive dead-letter queue peek operation.
/// </summary>
/// <param name="Entries">Matched DLQ entries (at most <c>maxMatches</c>).</param>
/// <param name="ScannedCount">Total DLQ entries inspected during the scan.</param>
/// <param name="HasMore"><see langword="true"/> when additional matching or unscanned rows remain beyond scan/match bounds.</param>
public sealed record DeadLetterPeekBatch(
    IReadOnlyList<DeadLetterQueueEntry> Entries,
    int ScannedCount,
    bool HasMore);
```

### 2. `src/ServiceBroker.Net.Tests/Unit/SelectiveDlqManagementServiceUnitTests.cs`
Unit tests covering:
- `DeadLetterRouter`: default routing vs custom `DeadLetterEndpoint` routing (`OriginalEndpoint` preserved, target URI `//prefix/services/shared-errors/dlq`, `RequeueRawDeadLetterAsync` does NOT redirect, defensive self-loop rejection, `EventId 3003` logged when redirected).
- `DeadLetterManagementService` with in-memory fake queue/transport/tx:
  - Filtered Peek returning matching subset + accurate `ScannedCount` + `HasMore` + byte-budget truncation (always permitting at least 1 message).
  - Selective Replay: matches subset, preserves non-matching & corrupt entries verbatim in exact FIFO order, increments `sb-dlq-replay-count` (`1`, then `2`), strips fault headers, resets `sb-redelivery-count = "0"`, sets `sb-replayed-at`, preserves `sb-original-endpoint`, routes back to `OriginalEndpoint` when replaying from shared DLQ, routes to explicit `TargetEndpoint` when provided, rejects nonexistent `TargetEndpoint` (`ManagementOperationValidationException`).
  - Selective Purge: by `MessageIds`, by `MessageType`, by `Reason = DeserializationFailed`, by `QueueEntryKeys` (corrupt row), and combined `MessageIds` + `QueueEntryKeys` preserving remaining entries in exact FIFO order.
  - Zero-match short-circuit: verifies **zero** `BeginTransactionAsync` / `ReceiveBatchAsync` calls when pre-flight finds 0 matches (both filtered and all-corrupt Replay), AND verifies `RollbackAsync` when a simulated concurrent race yields 0 matches inside the write transaction.
  - Multi-conversation-group `RECEIVE` simulation (transport returning partial batches `< 64` before `[]`) verifying the loop drains all conversation groups cleanly.
- `PipelineDiagnosticsService` surfaces `EndpointDiagnosticsDto.DeadLetterEndpoint` for both pre-configured and SQL-discovered endpoints configured in `EndpointRoutes`.

---

## Files to Modify (9)

1. [`src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs)
   - Add `public const int MessageDeadLetteredToCustomEndpoint = 3003;`.
2. [`src/ServiceBroker.Net.Service/Persistence/IDeadLetterQueueStore.cs`](../../../src/ServiceBroker.Net.Service/Persistence/IDeadLetterQueueStore.cs)
   - Replace/update `PeekAsync`:
     ```csharp
     Task<DeadLetterPeekBatch> PeekAsync(
         string schemaName,
         string deadLetterQueueName,
         string deadLetterMessageTypeUri,
         int maxMatches,
         int maxScanCount,
         long maxScanBytes,
         Func<DeadLetterQueueEntry, bool>? predicate = null,
         CancellationToken cancellationToken = default);
     ```
   - Add:
     ```csharp
     Task<bool> ServiceExistsAsync(
         IBrokerTransactionContext transaction,
         string serviceUri,
         CancellationToken cancellationToken = default);
     ```
3. [`src/ServiceBroker.Net.Service/Persistence/SqlDeadLetterQueueStore.cs`](../../../src/ServiceBroker.Net.Service/Persistence/SqlDeadLetterQueueStore.cs)
   - Implement streaming predicate- and byte-bounded `PeekAsync` using `SELECT TOP (@topCount)` where `topCount = maxScanCount + 1` (using `long` overflow guard):
     - Discard non-matching entries immediately during `SqlDataReader` iteration (only buffer up to `maxMatches` matched rows).
     - Stop scanning once `entries.Count >= maxMatches` (setting `HasMore = true` if another row exists), `scanned >= maxScanCount`, or cumulative scanned bytes exceed `maxScanBytes` (always allowing at least 1 message).
     - Set `HasMore = true` when a `(maxScanCount + 1)`-th row or byte-budget truncation stops the scan.
   - Implement `ServiceExistsAsync` with parameterized query against `sys.services WHERE name = @serviceUri`.
4. [`src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs`](../../../src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs)
   - Add optional `EndpointRoutingResolver? routingResolver = null` constructor parameter (already registered as `Singleton` in DI before `DeadLetterRouter`).
   - In `SendToDeadLetterAsync`:
     - Resolve effective `deadLetterEndpoint` from `endpoint.DeadLetterEndpoint ?? routingResolver?.Resolve(endpoint.EndpointName)?.DeadLetterEndpoint`.
     - If non-null and not a defensive self-loop (throw `InvalidOperationException` on self-loop), send canonical `DeadLetterEnvelope` (keeping `OriginalEndpoint = endpoint.EndpointName` and `OriginalService = endpoint.ServiceUri`) to `TopologyModel.FormatEndpointDeadLetterServiceUri(model.ServicePrefix, deadLetterEndpoint)` using `model.DlqContractUri` and `model.DlqMessageTypeUri`, and emit `EventId 3003` (`MessageDeadLetteredToCustomEndpoint`).
     - Otherwise keep existing behavior targeting `endpoint.DeadLetterServiceUri` and emitting `EventId 3001`.
     - Keep `ServiceBrokerMetrics.RecordMessageDeadLettered(endpoint.EndpointName, reason)` attributing faults to the originating endpoint.
   - In `RequeueRawDeadLetterAsync`: **always** send verbatim to `endpoint.DeadLetterServiceUri` (never follow `DeadLetterEndpoint`).
5. [`src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs`](../../../src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs)
   - Add optional `EndpointRoutingResolver? routingResolver = null` constructor parameter.
   - In `RegisterEndpointAsync`, attach any configured `DeadLetterEndpoint` from `routingResolver` when building/registering the `EndpointTopologyDefinition`.
6. [`src/ServiceBroker.Net.Service/Management/TopologyManagementService.cs`](../../../src/ServiceBroker.Net.Service/Management/TopologyManagementService.cs)
   - Preserve `e.DeadLetterEndpoint` in `ValidateTopologyAsync`.
7. [`src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs)
   - Add optional `EndpointRoutingResolver? routingResolver = null` constructor parameter.
   - Populate `EndpointDiagnosticsDto.DeadLetterEndpoint` for both configured and SQL-discovered endpoints.
8. [`src/ServiceBroker.Net.Service/Management/DeadLetterManagementService.cs`](../../../src/ServiceBroker.Net.Service/Management/DeadLetterManagementService.cs)
   - Add `PeekDeadLettersAsync(string endpointName, int? maxCount, bool payloadInspectionAuthorized, DeadLetterPeekQuery? query, CancellationToken cancellationToken = default)` delegating from existing overloads:
     - Validate filters via `DeadLetterEntryFilter.CreateForPeek(query)`.
     - Call streaming `_deadLetterQueueStore.PeekAsync(...)` with `_options.MaxDeadLetterScanCount` and `_options.MaxDeadLetterScanBytes`.
     - Return `DeadLetterPeekResponse` including `ScannedCount` and `HasMore`.
   - Upgrade `ReplayDeadLettersAsync`:
     - Validate filters via `DeadLetterEntryFilter.CreateForReplay(request)`.
     - If `request.TargetEndpoint` is specified, validate via `SqlIdentifierValidator.ValidateEndpointName` and verify existence in `model.Endpoints` OR SQL `sys.services` (`_deadLetterQueueStore.ServiceExistsAsync`); throw `ManagementOperationValidationException` (`400 Bad Request`) if missing.
     - Execute **non-destructive read-only pre-flight** `PeekAsync(maxMatches: 1, maxScanCount, maxScanBytes, predicate)` before opening a `RECEIVE` write transaction; if 0 matching valid replayable entries exist, return immediately (`ReplayedCount = 0`, accurate `ScannedCount`/`SkippedCount`/`SkippedUnparseableCount`, zero `RECEIVE`, zero sequence churn, zero `POISON_MESSAGE_HANDLING` rollback risk).
     - Open single ACID SQL transaction, loop with `SelectiveReceiveBatchSize = 64` terminating strictly on `batch.Count == 0`, `replayedIds.Count == clampedMax`, `scanned >= maxScan`, or byte budget exceeded (never on `batch.Count < take`).
     - Skip system messages handled by `_systemHandler.TryHandleAsync` (do not count in `ScannedCount`/`SkippedCount`/`ReplayedCount`).
     - Resolve per-entry replay target precedence: `request.TargetEndpoint` > valid `dlqEnvelope.OriginalEndpoint` > `validEndpoint`.
     - Mutate envelope via `PrepareReplayedEnvelope`: strip all 6 fault headers, preserve `sb-original-message-id` & `sb-original-endpoint`, reset `sb-redelivery-count = "0"`, set `sb-replayed-at` (UTC ISO-8601 `"O"`), increment `sb-dlq-replay-count` (`1`, `2`, ..., clamped at `int.MaxValue`).
     - Re-enqueue non-matching, corrupt, and leftover batch entries verbatim in original FIFO order via `_deadLetterRouter.RequeueRawDeadLetterAsync`.
     - Concurrent-race guard: if `replayedIds.Count == 0` inside the write transaction, explicitly `await txContext.RollbackAsync(cancellationToken)`.
     - Return `DeadLetterReplayResponse` maintaining `ReplayedCount + SkippedCount == ScannedCount` and `SkippedCount >= SkippedUnparseableCount`.
   - Upgrade `PurgeDeadLettersAsync`:
     - Keep `Confirm == true` and `ManagementGuard.EnsureWriteAllowed` checks.
     - Preserve unfiltered FIFO fast path when `!filter.HasAnyFilter` (updating `ScannedCount = purged`, `SkippedCount = 0`).
     - Filtered path: validate via `DeadLetterEntryFilter.CreateForPurge(request)`, run non-destructive pre-flight `PeekAsync(maxMatches: 1)` zero-match short-circuit, single-transaction `RECEIVE` loop (`SelectiveReceiveBatchSize = 64`, never terminating on `batch.Count < take`, stopping early once all unique `QueueEntryKeys` are found when filtering solely by keys), verbatim FIFO re-enqueue of non-matching entries via `_deadLetterRouter.RequeueRawDeadLetterAsync`, explicit `RollbackAsync` if concurrent race leaves `purged == 0`, and return `DeadLetterPurgeResponse` maintaining `PurgedCount + SkippedCount == ScannedCount`.
9. [`src/ServiceBroker.Net.Tests/Unit/ManagementSecurityKestrelE2ETests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ManagementSecurityKestrelE2ETests.cs)
   - Update `FakeDeadLetterQueueStore` to implement the updated `IDeadLetterQueueStore` contract.

---

## Deterministic Gate (Wave 2)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
