# Wave 2: `MessageDispatcher` Decomposition, `DeliverySettlementFactory` & `DeliverySettlementRequest` Factories

- **Execution Order:** Wave 2 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`, after Wave 1 gate passes).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Client` **Major #3** (`MessageDispatcher.ExecuteAttemptWithRetriesAsync` decomposition & settlement creation split), **Minor #6** (`DeliverySettlementRequest` static factories), and remaining **Minor #9** (`MessageDispatcher` null guards).
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-client-outgoing-pipeline-and-request-factory.md`](./wave-1-client-outgoing-pipeline-and-request-factory.md), and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Add Static Factories to `DeliverySettlementRequest` (*Client Minor #6*)

Refactor [`src/ServiceBroker.Net.Client/Transport/DeliverySettlementRequest.cs`](../../../src/ServiceBroker.Net.Client/Transport/DeliverySettlementRequest.cs):

1. Keep the existing 13-parameter `internal sealed record DeliverySettlementRequest(...)` primary constructor **intact** so tests exercising all `ClientNackAction` enum values (including `ClientNackAction.Unspecified` in [`ClientTransportAndConfiguratorSplitUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientTransportAndConfiguratorSplitUnitTests.cs)) continue compiling and passing cleanly.
2. Add five intent-revealing static factory methods validating `ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId)`:
   - `Ack(string deliveryId, IReadOnlyList<OutgoingTransportMessage>? downstreamSends = null, IReadOnlyList<OutgoingTransportMessage>? downstreamPublishes = null, ReadOnlyMemory<byte>? responseEnvelopeBytes = null)`
   - `Discard(string deliveryId)`
   - `DelayedRedelivery(string deliveryId, int delaySeconds, string? exceptionType = null, string? faultMessage = null, int retryAttempts = 0)`
   - `DeadLetter(string deliveryId, DeadLetterReason reason, string? exceptionType = null, string? faultMessage = null, string? stackTrace = null, int retryAttempts = 0)`
   - `RequestFault(string deliveryId, string? exceptionType = null, string? faultMessage = null, string? stackTrace = null, int retryAttempts = 0, string? faultErrorCode = null)`
3. Update [`AtomicOutgoingBuffer.cs`](../../../src/ServiceBroker.Net.Client/Runtime/AtomicOutgoingBuffer.cs#L125-L138) (`CreateAckSettlement`) to delegate directly to `DeliverySettlementRequest.Ack(deliveryId, sends, publishes, _responseEnvelopeBytes)`, preserving non-null immutable read-only `[]` / `[.. _sends]` snapshots verified by [`ClientDispatcherAndBufferUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientDispatcherAndBufferUnitTests.cs#L130-L157).

---

## Step 2: Evolve `DeliveryFailureSettlementFactory` → `DeliverySettlementFactory`

Replace [`src/ServiceBroker.Net.Client/Runtime/DeliveryFailureSettlementFactory.cs`](../../../src/ServiceBroker.Net.Client/Runtime/DeliveryFailureSettlementFactory.cs) with `src/ServiceBroker.Net.Client/Runtime/DeliverySettlementFactory.cs` (deleting `DeliveryFailureSettlementFactory.cs`, `RCS1060`):

1. Rename `internal static class DeliveryFailureSettlementFactory` → `internal static class DeliverySettlementFactory`.
2. Preserve existing methods (rewriting internal `new DeliverySettlementRequest(...)` calls to use `DeliverySettlementRequest.DeadLetter`, `.RequestFault`, and `.DelayedRedelivery`):
   - `CreateEnvelopeDeserializationFailure(string deliveryId, Exception exception)`
   - `CreateTerminalFailure(string deliveryId, bool expectsResponse, Exception exception, RetryPolicyDefinition immediatePolicy, RetryPolicyDefinition delayedPolicy, int retryAttempt, int currentRedeliveryAttempt, ServiceBrokerClientOptions options)`
   - `FormatFaultMessage(string message)`
3. Add the consolidated expired & unhandled settlement factories previously inline inside `MessageDispatcher` (`L171–189`, `L216–239`):
   - `CreateExpiredMessage(string deliveryId, Guid messageId, DateTimeOffset expiresAt, ExpiredMessagePolicy policy)` returning `(DeliverySettlementRequest Settlement, string MetricOutcome)`:
     - `ExpiredMessagePolicy.MoveToDeadLetter` → `(DeliverySettlementRequest.DeadLetter(deliveryId, DeadLetterReason.MessageExpired, typeof(TimeoutException).FullName, $"Message '{messageId}' expired at {expiresAt:O} UTC prior to consumption."), ServiceBrokerDiagnostics.Outcomes.ExpiredDeadLetter)`
     - Otherwise → `(DeliverySettlementRequest.Discard(deliveryId), ServiceBrokerDiagnostics.Outcomes.ExpiredDiscard)`
   - `CreateUnhandledMessage(string deliveryId, string endpointName, string messageType, UnhandledMessagePolicy policy)` returning `(DeliverySettlementRequest Settlement, string MetricOutcome)`:
     - Validate `deliveryId`, `endpointName`, `messageType`.
     - `UnhandledMessagePolicy.LogAndDiscard` / `UnhandledMessagePolicy.Discard` → `(DeliverySettlementRequest.Discard(deliveryId), ServiceBrokerDiagnostics.Outcomes.Discard)`
     - Otherwise → `(DeliverySettlementRequest.DeadLetter(deliveryId, DeadLetterReason.UnhandledMessageType, typeof(InvalidOperationException).FullName, $"No consumer registered on endpoint '{endpointName}' for message type '{messageType}'."), ServiceBrokerDiagnostics.Outcomes.DeadLetter)`

---

## Step 3: Decompose `MessageDispatcher` with Zero Happy-Path Allocation Regression

Refactor [`src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs`](../../../src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs):

1. **Null guards (*Client Minor #9*):**
   - In the constructor (`L51–67`), add `ArgumentNullException.ThrowIfNull` guards for `scopeFactory`, `config`, `registry`, `serializer`, `upcasterPipeline`, and `logger`.
   - In `DispatchAsync` (`L69–75`), add `ArgumentNullException.ThrowIfNull(endpoint)` and `ArgumentNullException.ThrowIfNull(delivery)` at method entry (preserving non-async `Task<DeliverySettlementRequest>` return).
2. **Route expired & unhandled settlements through `DeliverySettlementFactory` + zero-LINQ matching:**
   - `EvaluateExpiredMessage` calls `DeliverySettlementFactory.CreateExpiredMessage(...)`, sets `ServiceBrokerDlqReason` activity tag when `ExpiredMessagePolicy.MoveToDeadLetter`, logs `LogExpiredMessageDiscarded` (`EventId = 2011`) when discarding, and records `RecordMessageConsumed`.
   - `EvaluateUnhandledMessage` replaces `endpoint.ConsumerBindings.Where(...).ToList()` LINQ allocation with a zero-LINQ loop using `MessageEnvelopeMatcher.MatchesMessageType(envelope, binding.MessageTypeUrn)` (and fast-pathing 0/1 matches), then calls `DeliverySettlementFactory.CreateUnhandledMessage(...)`, logs `LogUnhandledMessage` (`EventId = 2010`) only for `UnhandledMessagePolicy.LogAndDiscard`, and records `RecordMessageConsumed`.
3. **Decompose `ExecuteAttemptWithRetriesAsync` (`L242–376`, 135 lines) into shallow helpers:**
   - Build attempt dispatch metadata once before the retry loop (using locals or a private `readonly record struct RetryExecutionPlan` — never allocating extra heap objects).
   - **`ExecuteSingleAttemptAsync` (`async ValueTask<DeliverySettlementRequest>` — CRITICAL for `Perf01`):**
     - **MUST** return `ValueTask<DeliverySettlementRequest>`, NOT `Task<DeliverySettlementRequest>`, so synchronous completions incur zero extra `Task<T>` or boxed state-machine allocations.
     - Guard `delivery.BrokerInfo with { RetryAttempt = retryAttempt, RedeliveryAttempt = currentRedeliveryAttempt }` so attempt `0` with matching `RedeliveryAttempt` reuses `delivery.BrokerInfo` directly without cloning.
     - Open `await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();` inside `ExecuteSingleAttemptAsync` so a failed attempt's DI scope (`DbContext`s, scoped services) is disposed **immediately** upon failure — before any Tier 1 retry backoff delay sleeps.
     - Catch `Exception`: clear `outgoingBuffer.Clear()` in catch before rethrowing so downstream buffered sends/publishes/responses from failed or canceled attempts never leak.
     - Record `ServiceBrokerMetrics.RecordMessageConsumed(endpoint.EndpointName, ServiceBrokerDiagnostics.Outcomes.Ack, ...)` and return `outgoingBuffer.CreateAckSettlement(delivery.DeliveryId)` on success.
   - **`InvokeConsumerGroupsAsync` (non-async single-binding fast path):**
     - When `singleConsumerTypes is not null`, return `DispatchMessageGroupAsync(...)` directly (zero extra async state machine).
     - Delegate multi-group iteration to a small `private async Task InvokeMultipleConsumerGroupsAsync(...)` helper only hit when `matchedBindings` spans multiple CLR contract types.
   - **`TryScheduleImmediateRetryAsync` (`ValueTask<bool>` or `Task<bool>` — failure path only):**
     - Checks `unwrapped is not MessageSerializationException && immediatePolicy.ShouldRetry(unwrapped) && immediatePolicy.TryGetDelay(retryAttempt, out TimeSpan immediateDelay)`.
     - Sets 1-based `ServiceBrokerRetryAttempt` Activity tag, increments `ServiceBrokerMetrics.RecordMessageRetried(..., RetryTiers.Immediate)`, logs `LogImmediateRetryScheduled` (`EventId = 2001`), awaits `Task.Delay(immediateDelay, _timeProvider, cancellationToken)` when `immediateDelay > TimeSpan.Zero`, and returns `true` (or `false` when exhausted/non-retryable).
   - **`SettleTerminalFailure` (private helper):**
     - Calls `ServiceBrokerDiagnostics.RecordException(consumeActivity, unwrapped)`, invokes `DeliverySettlementFactory.CreateTerminalFailure(...)`, sets `ServiceBrokerDlqReason` tag on `consumeActivity` when `DeadLetter`, records `ServiceBrokerMetrics.RecordMessageConsumed`, and returns `settlement`.
4. **Preserve cancellation contract:**
   - Outer `while (true)` loop awaits `ExecuteSingleAttemptAsync(...)`; keep `catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)` propagating caller cancellation without metrics/NACK, while consumer-internal `OperationCanceledException` falls into `catch (Exception ex) when (ex is not OutOfMemoryException)` and flows through `TryScheduleImmediateRetryAsync` / `SettleTerminalFailure`.
   - Preserve exact `[LoggerMessage]` EventIds (`2001`, `2010`, `2011`), EventNames, levels, and parameter order.

---

## Step 4: Tests & Wave 2 Verification Gate

1. Update [`ClientDispatcherAndBufferUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientDispatcherAndBufferUnitTests.cs) from `DeliveryFailureSettlementFactory` to `DeliverySettlementFactory`.
2. Expand `src/ServiceBroker.Net.Tests/Unit/ClientPipelineAndDispatcherRefactorUnitTests.cs` with Wave 2 tests:
   - `DeliverySettlementRequest`: `Ack`, `Discard`, `DelayedRedelivery`, `DeadLetter`, `RequestFault` factories + `ArgumentException` on null/whitespace `deliveryId` (while verifying positional ctor with `ClientNackAction.Unspecified` still works).
   - `DeliverySettlementFactory`: `CreateExpiredMessage` (`MoveToDeadLetter` vs `Discard`) and `CreateUnhandledMessage` (`LogAndDiscard`, `Discard`, `MoveToDeadLetter`).
   - `MessageDispatcher`: constructor null guards for all 6 required parameters, `DispatchAsync` null guards (`endpoint`, `delivery`), DI scope disposed **before** Tier 1 retry backoff delay begins, and consumer-internal `OperationCanceledException` treated as failure (retried/NACKed) rather than aborting delivery.
3. Run Wave 2 deterministic gate (retrying MSBuild/testhost commands with `BypassSandbox: true` if needed):
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --no-build -o obj/pack-check` and `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --no-build -o obj/pack-check` (delete `obj/pack-check`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
   - `dotnet test --no-build --filter "FullyQualifiedName~Perf01MicroBenchmarkSerializationHashingAndDispatchOverhead" --verbosity normal` — confirm `filters <= 2` `< 8,192 B/op` and all filter counts `< 0.5 ms/op`.
