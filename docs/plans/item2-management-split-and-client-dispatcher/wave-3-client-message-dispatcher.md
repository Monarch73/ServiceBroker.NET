# Wave 3: `ServiceBroker.Net.Client` `MessageDispatcher` Decomposition & `DeliveryFailureSettlementFactory`

- **Execution Order:** Wave 3 of 4 (runs **sequentially after Wave 2**, before Wave 4).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Waves 1 and 2 must be green. Read [`README.md`](./README.md), [`wave-2-client-atomic-buffer.md`](./wave-2-client-atomic-buffer.md), and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Goal & Package Validation Guarantee

Decompose the 282-line `MessageDispatcher.DispatchAsync` method into cohesive helpers and a pure `DeliveryFailureSettlementFactory`, eliminate the 12-parameter `DispatchTypedDelegate` clump via a `private readonly record struct AttemptDispatchContext`, fix `ConsumeContextAccessor.Current` restoration in `try`/`finally` (Client Clean Code Minor #6), and widen `LogImmediateRetryScheduled` `delayMs` from `int` to `long` (Toolchain/Client Minor #6).

`MessageDispatcher`'s constructor and `DispatchAsync(ClientEndpointRegistration, ReceivedClientDelivery, CancellationToken)` signature remain unchanged (`ServiceBrokerClientHostedService` & DI untouched; zero public API changes).

---

## Part 1: Extract `Runtime/DeliveryFailureSettlementFactory.cs`

Create `src/ServiceBroker.Net.Client/Runtime/DeliveryFailureSettlementFactory.cs` (`internal static class`, file-scoped `namespace ServiceBroker.Net.Client.Runtime;`):

1. **`CreateEnvelopeDeserializationFailure(string deliveryId, Exception exception)`** -> `DeliverySettlementRequest`
   - Produces `DeadLetter` with `DeadLetterReason.DeserializationFailed`, `exception.GetType().FullName`, and scrubbed/truncated `FormatFaultMessage(exception.Message)`.

2. **`CreateTerminalFailure(...)`** -> `(DeliverySettlementRequest Settlement, string MetricOutcome)`
   - Parameters: `(string deliveryId, bool expectsResponse, Exception exception, RetryPolicyDefinition immediatePolicy, RetryPolicyDefinition delayedPolicy, int retryAttempt, int currentRedeliveryAttempt, ServiceBrokerClientOptions options)`.
   - **CRITICAL INVARIANT:** Request/Response fault fast-path (`FR-031`) MUST check **`expectsResponse`** (`delivery.ExpectsResponse`), NOT `envelope.ResponseService is not null` (`Phase7RequestResponseUnitTests.cs:169-222`).
   - Exact precedence:
     1. `expectsResponse` -> `DeliverySettlementRequest` with `RequestFault` (outcome `ServiceBrokerDiagnostics.Outcomes.Fault`, optional scrubbed `StackTrace` when `options.IncludeExceptionDetailsInFaults` is `true`).
     2. `!isDeserializationFailure && delayedPolicy.ShouldRetry(exception) && delayedPolicy.TryGetDelay(currentRedeliveryAttempt, out TimeSpan delayedWait)` -> `DelayedRedelivery` (outcome `ServiceBrokerDiagnostics.Outcomes.DelayedRedelivery`, `delaySeconds = Math.Max(ServiceBrokerClientDefaults.MinDelayedRedeliverySeconds, (int)Math.Ceiling(delayedWait.TotalSeconds))`).
     3. Else -> `DeadLetter` (outcome `ServiceBrokerDiagnostics.Outcomes.DeadLetter`; reason = `DeserializationFailed` if `exception is MessageSerializationException`, else `(immediatePolicy.ShouldRetry(exception) || delayedPolicy.ShouldRetry(exception)) && (retryAttempt > 0 || currentRedeliveryAttempt > 0) ? RetryExhausted : NonRetryableException`; optional scrubbed `StackTrace` when `options.IncludeStackTraceInDeadLetters` is `true`).

3. **`FormatFaultMessage(string message)`** -> `string`
   - Calls `SensitiveDataRedactor.ScrubSecrets(message)` and truncates to `FaultMetadata.MaxFaultMessageLength` (`2_048`).

---

## Part 2: Decompose `Runtime/MessageDispatcher.cs`

Refactor `MessageDispatcher.cs` into small, shallow, cohesive private helpers preserving exact OTel Activity, logging, and metric semantics:

1. **`TryDeserializeEnvelope`:** Runs **before** `StartClientConsumeActivity` (no `consumeActivity` tags/exceptions on envelope-level failure), preserves `catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)`, records `Outcomes.DeadLetter`, returns `DeliveryFailureSettlementFactory.CreateEnvelopeDeserializationFailure(...)`.
2. **`EvaluateExpiredMessage`:** Checks `envelope.ExpiresAt <= _timeProvider.GetUtcNow()`; handles `ExpiredMessagePolicy.MoveToDeadLetter` (`ServiceBrokerDlqReason = MessageExpired` tag + `Outcomes.ExpiredDeadLetter`) vs `Discard` (`LogExpiredMessageDiscarded` + `Outcomes.ExpiredDiscard`).
3. **`EvaluateUnhandledMessage`:** Resolves `matchedBindings`; handles `UnhandledMessagePolicy.LogAndDiscard` / `Discard` / `MoveToDeadLetter` when empty.
4. **`ExecuteAttemptWithRetriesAsync`:**
   - Pre-computes `currentRedeliveryAttempt`, `combinedFilters`, and pre-groups `matchedBindings` by `MessageType` into `(Type MessageType, Type[] ConsumerTypes)[]` once before the retry loop.
   - Per attempt: fresh `AtomicOutgoingBuffer`, `attemptBrokerInfo`, `AsyncServiceScope`, invokes `DispatchTypedDelegate` for each message-type group.
   - On success: records `Outcomes.Ack`, returns `outgoingBuffer.CreateAckSettlement(delivery.DeliveryId)`.
   - On `OperationCanceledException when cancellationToken.IsCancellationRequested`: `outgoingBuffer.Clear(); throw;`.
   - On `Exception ex when (ex is not OutOfMemoryException)`: `outgoingBuffer.Clear()`, unwraps `TargetInvocationException`, handles Tier 1 immediate retry (`LogImmediateRetryScheduled` with `long delayMs = (long)immediateDelay.TotalMilliseconds`), or records exception on `consumeActivity` and delegates terminal classification to `DeliveryFailureSettlementFactory.CreateTerminalFailure`.
5. **`AttemptDispatchContext` (`private readonly record struct`) & `ConsumeContextAccessor.Current` Restoration:**
   - Shrink `DispatchTypedDelegate` from 12 -> 4 parameters and `DispatchTypedAsync<TMessage>` from 11 -> 3 parameters via `private readonly record struct AttemptDispatchContext(...)`.
   - Inside `DispatchTypedAsync<TMessage>`, wrap `FilterPipelineExecutor.ExecuteConsumeFiltersAsync(...)` with `ConsumeContext? previous = accessor.Current; accessor.Current = consumeContext; try { ... } finally { accessor.Current = previous; }`.

---

## Part 3: Expand `src/ServiceBroker.Net.Tests/Unit/ClientDispatcherAndBufferUnitTests.cs`

Add unit tests covering:
1. **`DeliveryFailureSettlementFactory`:**
   - `RequestFault` triggered strictly by `expectsResponse == true` (even when `ResponseService` is `null`), including `IncludeExceptionDetailsInFaults` true/false.
   - `DelayedRedelivery` 1-second floor (`MinDelayedRedeliverySeconds`), `MessageSerializationException` bypassing retry policies straight to `DeadLetter(DeserializationFailed)`.
   - `DeadLetter` reason matrix (`DeserializationFailed`, `RetryExhausted` when `retryAttempt > 0` or `currentRedeliveryAttempt > 0`, `NonRetryableException` otherwise), `IncludeStackTraceInDeadLetters` toggle, secret redaction & `FaultMetadata.MaxFaultMessageLength` truncation.
2. **`ConsumeContextAccessor.Current` Restoration:**
   - Verify `ConsumeContextAccessor.Current` is restored cleanly after `DispatchAsync` succeeds, after consumer exception, and across polymorphic consumer message-type groups.

---

## Verification Gate (End of Wave 3)

1. `dotnet format --verify-no-changes --no-restore`
2. `dotnet build --no-restore` (zero warnings, `<EnablePackageValidation>true</EnablePackageValidation>` passes)
3. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass, including `ClientDispatcherAndBufferUnitTests`)
