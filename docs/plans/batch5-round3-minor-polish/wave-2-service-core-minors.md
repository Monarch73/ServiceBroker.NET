# Wave 2: `ServiceBroker.Net.Service` — Core, Broker, Transport & Infrastructure Minors

- **Execution Order:** Wave 2 of 4 (sequential `dotnet-implementer`, `Workspace: "inherit"`, after Wave 1 gate passes).
- **Source Findings:** [`docs/todo5.md`](../../todo5.md) Section 2 (`Service` Minors `#1`, `#2`, `#3`, `#5`, `#6`, `#9`) + 2 Batch 3 review bonus fixes (`ReplyReceiveWorker.DetectFaultEnvelope` and `DialogPoolManager.RecoverBrokenSlotAsync`).
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-client-minors.md`](./wave-1-client-minors.md), and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Unused Usings, Dead Members & Member Ordering (`Minors #1, #2, #9`)

1. **Minor #1 — Remove unused `using` directives:**
   - [`EndpointRoutingResolver.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointRoutingResolver.cs): remove `using ServiceBroker.Net.Service.Infrastructure;`.
   - [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs): remove `using ServiceBroker.Net.Protocol;`.
2. **Minor #2 — Dead/unused members & stale XML doc:**
   - [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs): remove `CreditsDelegated` from `ReceiveIterationOutcome` and its 3 construction sites.
   - [`DeliveredBrokerMessage.cs`](../../../src/ServiceBroker.Net.Service/Broker/DeliveredBrokerMessage.cs) & `EndpointReceiveWorker.CreateOutboundDelivery`: remove unused `int RetryAttempt`.
   - [`InitiatorBusCleanerWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/InitiatorBusCleanerWorker.cs): remove unused `List<Action> postCommitActions` parameter from `ProcessBusCleanerBatchAsync` and discard `_` in caller lambda.
   - [`RequestFaultEnvelopeFactory.cs`](../../../src/ServiceBroker.Net.Service/Broker/RequestFaultEnvelopeFactory.cs): update XML `<see cref="EndpointReceiveCoordinator"/>` → `<see cref="MessageSettlementProcessor"/>`.
   - **Keep** `internal static SqlBrokerTransactionContext.Wrap(...)` (21 active integration test call sites).
3. **Minor #9 — [`SqlTransientErrorDetector.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/SqlTransientErrorDetector.cs):**
   - Move private `MatchesSqlErrorNumber` overloads below public `ComputeBackoffDelay`.

---

## Step 2: Collapse `SqlQueueReceiveLoop.RunCoreAsync` (`Minor #3`)

1. Collapse 13-parameter generic `RunCoreAsync<TConnection, TTransaction>` in [`SqlQueueReceiveLoop.cs`](../../../src/ServiceBroker.Net.Service/Broker/SqlQueueReceiveLoop.cs) directly into `RunAsync` operating on `IBrokerTransactionFactory`, `IBrokerConnectionSession`, `IBrokerTransactionContext`, and `IServiceBrokerTransport`.
2. Update the 2 unit tests in [`ServiceDuplicationAndConstantsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceDuplicationAndConstantsUnitTests.cs) (`SqlQueueReceiveLoop_RunCoreAsync_*`) to call `SqlQueueReceiveLoop.RunAsync(...)` using minimal fakes of those interfaces (removing now-unused `FakeAsyncDisposable`).

---

## Step 3: Helper & Control-Flow Deduplication (`Minor #5`)

1. **[`Program.cs`](../../../src/ServiceBroker.Net.Service/Program.cs):** Collapse duplicated Kestrel `Listen` branches into a single `if (configuredHttpPort.HasValue || configuredGrpcPort.HasValue || string.IsNullOrWhiteSpace(explicitUrls))` block computing `httpPort` and `grpcPort` once.
2. **[`SqlQueueReceiveLoop.cs`](../../../src/ServiceBroker.Net.Service/Broker/SqlQueueReceiveLoop.cs), [`DelayedRetryWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs), [`InitiatorBusCleanerWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/InitiatorBusCleanerWorker.cs):** Extract `internal static async Task<ITopologyModel?> TryInitializeTopologyAsync(ITopologyStateProvider topologyStateProvider, CancellationToken stoppingToken)` (wait — use `TopologyModel?` in Wave 2 if `ITopologyStateProvider.CurrentModel` widens in Wave 3, or `ITopologyModel?` directly since `TopologyModel : ITopologyModel`). Use it in both workers.
3. **Create `src/ServiceBroker.Net.Service/Transport/ServiceBrokerTransportExtensions.cs`** (`internal static class`, `namespace ServiceBroker.Net.Service.Transport;`):
   - Add `public static async Task<bool> TryEndConversationIgnoringDialogErrorsAsync(this IServiceBrokerTransport transport, IBrokerTransactionContext transaction, Guid conversationHandle, CancellationToken cancellationToken = default)` (returns `true` if ended, `false` if `SqlTransientErrorDetector.IsDialogStateError(ex)` ignored).
   - Replace all 5 duplicated catch blocks:
     - [`ServiceBrokerSystemMessageHandler.cs`](../../../src/ServiceBroker.Net.Service/Transport/ServiceBrokerSystemMessageHandler.cs) (delete private `TryEndConversationAsync`)
     - [`DelayedRetryWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs)
     - [`DialogPoolManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs) (preserving `didRotate = await _transport.TryEndConversationIgnoringDialogErrorsAsync(...)`)
     - [`MessageSettlementProcessor.cs`](../../../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs)
     - [`ReplyReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/ReplyReceiveWorker.cs)
4. **[`MulticastPublishEndpoint.cs`](../../../src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs):** Extract a private slot-recovery helper removing the duplicated recovery loop body.
5. **[`RequestFaultEnvelopeFactory.cs`](../../../src/ServiceBroker.Net.Service/Broker/RequestFaultEnvelopeFactory.cs) & [`DeadLetterRouter.cs`](../../../src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs):** Extract `internal static string ScrubAndTruncateFaultMessage(string rawMessage)` on `RequestFaultEnvelopeFactory` and reuse it in `DeadLetterRouter` (preserving `DeadLetterRouter.SanitizeFaultMetadata` behavior).
6. **[`DelayedRetryScheduler.cs`](../../../src/ServiceBroker.Net.Service/Broker/DelayedRetryScheduler.cs):** Reuse `EndpointReceiveWorker.ParseRedeliveryAttempt(originalEnvelope)`.
7. **[`SqlIdentifierValidator.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/SqlIdentifierValidator.cs):** Drop redundant `servicePrefix.Contains("//", StringComparison.Ordinal) &&` guard before `.IndexOf("//", 2, StringComparison.Ordinal) >= 0`.

---

## Step 4: Inline Literals, Placeholders & Batch 3 Bonus Fixes (`Minor #6` + Bonus)

1. Promote inline literals to `PascalCase` constants at the top of each type:
   - `100` → `public const int DefaultDegradedTransmissionQueueThreshold = 100;` on [`ServiceBrokerHealthCheckOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ServiceBrokerHealthCheckOptions.cs)
   - `1000` → `private const int MillisecondsPerSecond = 1_000;` and `3000` → `private const int MaxEndConversationErrorDescriptionLength = 3_000;` on [`SqlServiceBrokerTransport.cs`](../../../src/ServiceBroker.Net.Service/Transport/SqlServiceBrokerTransport.cs)
   - [`BrokerEngine.cs`](../../../src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs): slice `rawId[..Math.Min(MaxServiceInstanceIdLength, rawId.Length)]` instead of `Environment.MachineName.Length + 33`.
   - Standardize `"unknown"` via `internal const string UnknownMessageType = "unknown";` in [`ServiceBrokerServiceDefaults.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs) across [`BrokerGrpcService.cs`](../../../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs), [`MulticastPublishEndpoint.cs`](../../../src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs), and [`RequestReplyCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/RequestReplyCoordinator.cs).
2. **Batch 3 Bonus #1 — [`ReplyReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/ReplyReceiveWorker.cs):** In `DetectFaultEnvelope`, catch `Exception ex when (ex is MessageSerializationException or MessageTooLargeException)`.
3. **Batch 3 Bonus #2 — [`DialogPoolManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs):** In `RecoverBrokenSlotAsync`, add `ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);` and `ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);`.

---

## Step 5: Expand Tests & Run Wave 2 Gate

1. Expand `src/ServiceBroker.Net.Tests/Unit/Round3MinorPolishUnitTests.cs` with Wave 2 tests:
   - `ServiceBrokerTransportExtensions.TryEndConversationIgnoringDialogErrorsAsync` returns `true` on success and `false` on dialog-state error (rethrows unrelated exceptions).
   - `ReplyReceiveWorker.DetectFaultEnvelope` treats `MessageTooLargeException` cleanly without throwing.
   - `DialogPoolManager.RecoverBrokenSlotAsync` rejects blank `targetServiceUri` and negative `slotIndex`.
   - `RequestFaultEnvelopeFactory.ScrubAndTruncateFaultMessage` scrubs secrets and truncates deterministically.
   - `SqlQueueReceiveLoop.TryInitializeTopologyAsync` returns `null` when cancelled during startup.
2. Run sequentially:
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
