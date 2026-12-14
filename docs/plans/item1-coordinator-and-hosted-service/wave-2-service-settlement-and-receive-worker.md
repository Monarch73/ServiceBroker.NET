# Wave 2: Service `MessageSettlementProcessor` & `EndpointReceiveWorker` Decomposition

- **Execution Order:** Wave 2 of 5 (Sequential, runs after Wave 1 gate passes).
- **Subagent:** `dotnet-implementer` (`Workspace: "inherit"`).
- **Goal:** Decompose `EndpointReceiveCoordinator.RunReceiveWorkerLoopAsync` (595 lines, up to 8 nesting levels) into cohesive single-responsibility collaborators (`MessageSettlementProcessor` and `EndpointReceiveWorker`), reducing `EndpointReceiveCoordinator` to thin stream-session lifecycle & telemetry coordination.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-service-consume-session-abstraction.md`](./wave-1-service-consume-session-abstraction.md), and inspect:
  - [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs) (post-Wave 1)
  - [`MinorItemsRegressionUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/MinorItemsRegressionUnitTests.cs) (`L68`–`L85`)

---

## Step 1: Extract Settlement Types (`Service/Broker/`)

Create each type in its own `.cs` file (`namespace ServiceBroker.Net.Service.Broker;`, LF endings, `RCS1060`):

1. **`SettlementOutcome.cs`**
   - `internal readonly record struct SettlementOutcome(bool CommitMessage, bool RollbackOuterTransaction);`
2. **`MessageSettlementProcessor.cs`**
   - `internal sealed class MessageSettlementProcessor` taking `(IServiceBrokerTransport transport, IBrokerMessageDispatcher dispatcher, SqlServerTransportOptions options, IMessageSerializer serializer, DeadLetterRouter deadLetterRouter, DelayedRetryScheduler delayedRetryScheduler, PoisonMessageGuard poisonGuard, TimeProvider timeProvider, ILogger logger, IReceiveCoordinatorCallbacks callbacks)`.
   - Keep `const string SavepointNamePrefix = "sb_msg_";` (or public `internal const` shared from top of type) and `[LoggerMessage]` events currently owned on settlement/poison paths (`EventId = 2003` `DeliveryLeaseExpired`, `EventId = 5002` `PoisonMessageQuarantined`) OR delegate telemetry/logging via `ILogger<EndpointReceiveCoordinator>` so category and `EventId` remain identical.
   - Public internal entry points:
     - `Task QuarantinePoisonMessageAsync(RegisteredEndpoint endpoint, IBrokerConnectionSession connectionSession, IBrokerTransactionContext transaction, ReceivedBrokerMessage message, MessageEnvelope? parsedEnvelope, string schemaName, int poisonThreshold, int redeliveryAttempt, CancellationToken cancellationToken)`
     - `Task<SettlementOutcome> ProcessSettlementAsync(RegisteredEndpoint endpoint, IBrokerConnectionSession connectionSession, IBrokerTransactionContext transaction, ReceivedBrokerMessage message, MessageEnvelope? parsedEnvelope, string savepointName, string deliveryId, bool expectsResponse, DeliverySettlement settlement, CreditWindow creditWindow, ISet<Guid> endedHandles, string schemaName, DateTimeOffset nowUtc, CancellationToken cancellationToken)`
     - `internal static DeadLetterReason ResolveDeadLetterReason(int rawReason, bool hasParsedEnvelope)` (moved cleanly out of `EndpointReceiveCoordinator`).
   - Decompose `ProcessSettlementAsync` into small shallow helpers:
     - `ProcessAckAsync(...)` (downstream sends, downstream publishes, request response + `EndConversation` ignoring dialog state errors).
     - `ProcessNackAsync(...)` dispatching to:
       - `ProcessRequestFaultAsync(...)` (`RequestFault` when `expectsResponse == true`, savepoint rollback, `RequestFaultEnvelopeFactory.CreateBytes`, `EndConversation`).
       - `ProcessDelayedRedeliveryAsync(...)` (`DelayedRedelivery` when `parsedEnvelope is not null`, savepoint rollback, `_delayedRetryScheduler.ScheduleAsync`).
       - `ProcessDeadLetterAsync(...)` (savepoint rollback, `ResolveDeadLetterReason`, `FaultMetadata`, `_deadLetterRouter.SendToDeadLetterAsync`).
     - `ProcessExpiredOrAbandonedAsync(...)` (`CreditWindow.TryReclaimOne`, `_callbacks.IncrementLeaseExpiration()` + `RecordLeaseExpired` + `LogDeliveryLeaseExpired` when `LeaseExpired`, `_poisonGuard.RecordFailure`, returning `RollbackOuterTransaction = true`).
   - **Invariant:** Whenever `TryRollbackToSavepointAsync` returns `false` (doomed transaction), call `_poisonGuard.RecordFailure(...)` and return `new SettlementOutcome(CommitMessage: false, RollbackOuterTransaction: true)`.

---

## Step 2: Extract Worker Coordinator Interface, Context & `EndpointReceiveWorker` (`Service/Broker/`)

Create each type in its own `.cs` file (`namespace ServiceBroker.Net.Service.Broker;`, LF endings, `RCS1060`):

1. **`IReceiveCoordinatorCallbacks.cs`**
   - Narrow internal callback surface implemented explicitly or internally by `EndpointReceiveCoordinator` so `EndpointReceiveWorker` and `MessageSettlementProcessor` have zero direct coupling back to the coordinator God class:
     - `Task WaitForGlobalWorkerSlotAsync(CancellationToken cancellationToken);`
     - `void ReleaseGlobalWorkerSlot();`
     - `void IncrementActiveSqlWorker(string endpointName);`
     - `void DecrementActiveSqlWorker(string endpointName);`
     - `void IncrementSqlReceiveRoundTrip();`
     - `void IncrementReceiveBatchCount(string endpointName);`
     - `int GetPoisonRollbackThreshold(string endpointName);`
     - `void MarkQueueDisabled(string endpointName, DateTimeOffset detectedAtUtc);`
     - `void ClearQueueDisabledState(string endpointName);`
     - `void IncrementLeaseExpiration();`
     - `void IncrementQuarantinedPoison();`
     - `string CurrentSchemaName { get; }`
2. **`ReceiveWorkerContext.cs`**
   - `internal sealed record ReceiveWorkerContext(RegisteredEndpoint Endpoint, IConsumeDeliverySession Session, CreditWindow CreditWindow, ConcurrentDictionary<string, PendingDelivery> Pending, int MaxBatchSize);`
3. **`EndpointReceiveWorker.cs`**
   - `internal sealed partial class EndpointReceiveWorker` taking `(IBrokerTransactionFactory transactionFactory, IServiceBrokerTransport transport, SqlServerTransportOptions options, IMessageSerializer serializer, ServiceBrokerSystemMessageHandler systemHandler, PoisonMessageGuard poisonGuard, MessageSettlementProcessor settlementProcessor, TimeProvider timeProvider, ILogger logger, IReceiveCoordinatorCallbacks callbacks)`.
   - Place constants at the top of the class (`private const string SavepointNamePrefix = "sb_msg_";`).
   - Move `[LoggerMessage]` methods `LogSlowConsumerDetected` (`EventId 2004`), `LogReceiveWorkerError` (`EventId 4001`), `LogConnectivityRecovered` (`EventId 4002`), and `LogQueueDisabledDetected` (`EventId 5001`) here, passing coordinator's `_logger` (`ILogger<EndpointReceiveCoordinator>`) to preserve exact logger category and EventIds.
   - Decompose `RunAsync(ReceiveWorkerContext workerContext, CancellationToken stopAcceptingToken, CancellationToken abortToken)` into shallow, focused methods (<= 3–4 nesting levels):
     - `AcquireCreditsAsync(CreditWindow, int maxBatchSize, CancellationToken)`
     - `ProcessBatchAsync(...)`: iterates batch messages, separates system messages (`_systemHandler.TryHandleAsync`), tracks `_callbacks.IncrementReceiveBatchCount`, delegates app messages to `ProcessApplicationMessageAsync(...)`, and commits or rolls back + clears `_poisonGuard` for committed keys.
     - `ProcessApplicationMessageAsync(...)`: peeks envelope (`TryPeekEnvelope`), parses redelivery count (`ParseRedeliveryAttempt`), enforces poison quarantine (`_poisonGuard.ShouldQuarantine`), acquires `SAVE TRANSACTION sb_msg_i` **before** `creditWindow.MarkDelivered()`, records OTel receive activity + metrics, creates `PendingDelivery`, dispatches `DeliveredBrokerMessage` via `session.SendDeliveryAsync` (reclaiming credit via `TryReclaimOne` on send error), awaits `WaitForSettlementAsync`, checks `SlowConsumerWarningThreshold`, and calls `_settlementProcessor.ProcessSettlementAsync(...)`.
     - `HandleWorkerOutageAsync(...)`: distinguishes cancellation vs `9617` queue-disabled detection, clears connection pool & disposes session on outage, computes backoff via `SqlTransientErrorDetector.ComputeBackoffDelay`, logs `4001`/`5001`, delays via `_timeProvider`.
     - `internal static TryPeekEnvelope(...)` and `internal static ParseRedeliveryAttempt(...)`.

---

## Step 3: Slim `EndpointReceiveCoordinator.cs` & Update Unit Tests

1. Update [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs):
   - Implement `IReceiveCoordinatorCallbacks`.
   - Retain the exact 13-parameter public constructor, constructing internal `_settlementProcessor` and `_receiveWorker` instances.
   - Retain all public/internal telemetry properties and methods untouched.
   - Decompose `RunStreamSessionAsync` cleanly with private helpers:
     - `ReadClientEventsLoopAsync(IConsumeDeliverySession, CreditWindow, ConcurrentDictionary<string, PendingDelivery>, string endpointName, CancellationTokenSource stopAcceptingCts, CancellationToken callCancellationToken)`
     - `AwaitSessionDrainOrAbortAsync(Task allWorkers, Task readerTask, CancellationTokenSource stopAcceptingCts, CancellationTokenSource abortCts, ConcurrentDictionary<string, PendingDelivery> pending, CancellationToken callCancellationToken)`
     - `AbandonAllPending(ConcurrentDictionary<string, PendingDelivery> pending)`
   - Remove the `ResolveDeadLetterReason` method from `EndpointReceiveCoordinator.cs` (now directly on `MessageSettlementProcessor`).
   - Target file length for `EndpointReceiveCoordinator.cs`: **~260–340 lines** (down from 1,315 lines).
2. Update [`MinorItemsRegressionUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/MinorItemsRegressionUnitTests.cs) (`L68`–`L85`): call `MessageSettlementProcessor.ResolveDeadLetterReason(...)`.
3. Create `src/ServiceBroker.Net.Tests/Unit/EndpointReceiveCoordinatorSplitUnitTests.cs` covering:
   - `GrpcConsumeStreamSession`: `AcceptAsync` returns `null` on empty stream, throws `RpcException(InvalidArgument)` when first frame != `Init`, and `SendLeaseExtendedAsync` safely tolerates `InvalidOperationException`/`ObjectDisposedException` on a closed stream without faulting.
   - `MessageSettlementProcessor`: tests ACK downstream sends/publishes/response, NACK `RequestFault` (with `expectsResponse` true vs false fallback to DLQ), `DelayedRedelivery`, `DeadLetter` (including savepoint failure triggering `RollbackOuterTransaction = true` + `_poisonGuard.RecordFailure`), `LeaseExpired` reclaiming credit, and `QuarantinePoisonMessageAsync` incrementing quarantine metric/count.
   - `EndpointReceiveCoordinator.RunStreamSessionAsync`: deterministic unit test with a fake `IConsumeDeliverySession` verifying `ConsumeClientEventKind.Drain` and stream registration/cleanup (`ActiveStreamCount`, `GetConnectedClients`) without real sockets.

---

## Step 4: Wave 2 Verification Gate

Run (after `dotnet restore /p:NuGetAudit=false` if needed):
1. `dotnet format --verify-no-changes --no-restore` -> exit `0`.
2. `dotnet build --no-restore` -> `0 Warning(s), 0 Error(s)`.
3. `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal` -> all unit tests pass (including `EndpointReceiveCoordinatorSplitUnitTests`).
