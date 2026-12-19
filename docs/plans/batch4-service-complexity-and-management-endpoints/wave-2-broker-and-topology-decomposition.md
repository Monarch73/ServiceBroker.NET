# Wave 2: `PendingDelivery`, `EndpointReceiveWorker` & `TopologyProvisioner` Decomposition

- **Execution Order:** Wave 2 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`, after Wave 1 gate passes).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Service` **Major #5** ([`PendingDelivery.cs`](../../../src/ServiceBroker.Net.Service/Broker/PendingDelivery.cs), [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs), [`TopologyProvisioner.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs)).
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-management-api-filter-and-diagnostics.md`](./wave-1-management-api-filter-and-diagnostics.md), and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Simplify [`PendingDelivery.cs`](../../../src/ServiceBroker.Net.Service/Broker/PendingDelivery.cs)

1. Extract a single locked lease-check helper replacing all 3 duplicate `lock (_leaseLock)` blocks in `WaitForSettlementAsync`:
   ```csharp
   private bool TryGetRemainingLeaseOrExpire(TimeProvider timeProvider, out TimeSpan remaining)
   {
       lock (_leaseLock)
       {
           if (_tcs.Task.IsCompleted)
           {
               remaining = TimeSpan.Zero;
               return false;
           }

           remaining = _leaseExpiresAt - timeProvider.GetUtcNow();
           if (remaining <= TimeSpan.Zero)
           {
               _tcs.TrySetResult(new DeliverySettlement(SettlementKind.LeaseExpired));
               remaining = TimeSpan.Zero;
               return false;
           }

           return true;
       }
   }
   ```
2. Simplify `WaitForSettlementAsync`:
   - Loop calling `if (!TryGetRemainingLeaseOrExpire(timeProvider, out TimeSpan remaining)) return await _tcs.Task.ConfigureAwait(false);`.
   - `try { return await _tcs.Task.WaitAsync(remaining, timeProvider, abortToken).ConfigureAwait(false); }`
   - `catch (TimeoutException) { /* Re-check lease expiry or concurrent extension/settlement on next iteration. */ }`
   - `catch (OperationCanceledException) { _tcs.TrySetResult(new DeliverySettlement(SettlementKind.Abandoned)); return await _tcs.Task.ConfigureAwait(false); }`
3. Preserve `TrySetAck`, `TrySetNack`, `TrySetAbandoned`, and `TryExtendLease` unchanged (with `maxLeaseExpiry` clamping).

---

## Step 2: Decompose [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs)

Keep all reliability and credit-accounting invariants intact while flattening nesting and eliminating oversized methods:

1. Add a private nested result type:
   ```csharp
   private readonly record struct ReceiveIterationOutcome(
       bool ShouldBreak,
       bool CreditsDelegated,
       int OutageAttempt);
   ```
2. Decompose **`RunAsync`**:
   - `TryAcquireGlobalSlotAsync(string endpointName, CancellationToken stopAcceptingToken)` — acquires global slot and increments active SQL worker counter, returning `bool`.
   - `EnsureOpenSessionAsync(IBrokerConnectionSession? session, CancellationToken stopAcceptingToken)` — disposes closed sessions and opens a new session with `ensureXactAbortOff: true`.
   - `ExecuteReceiveIterationAsync(ReceiveWorkerContext workerContext, string schemaName, int waitTimeoutMs, int acquiredCredits, int outageAttempt, IBrokerConnectionSession session, CancellationToken stopAcceptingToken, CancellationToken abortToken)` — begins transaction, calls `TryReceiveBatchAsync`, clears disabled state, logs recovery, commits empty batches, or delegates non-empty batches to `ProcessBatchAsync`.
   - Keep the outer `try/finally` owning `ReturnUnused(acquiredCredits)` when `!creditsDelegatedToBatch`, session disposal, `DecrementActiveSqlWorker`, and `ReleaseGlobalWorkerSlot`.
3. Decompose **`ProcessBatchAsync`**:
   - `TryHandleSystemMessageAsync(IBrokerTransactionContext transaction, ReceivedBrokerMessage message, ISet<Guid> endedHandles, CancellationToken abortToken)` — handles duplicate `EndDialog`/`Error` skipping and `_systemHandler.TryHandleAsync(...)`.
   - `TryQuarantinePoisonMessageAsync(ReceiveWorkerContext workerContext, IBrokerTransactionContext transaction, ReceivedBrokerMessage message, MessageEnvelope? parsedEnvelope, int poisonThreshold, int redeliveryAttempt, CancellationToken abortToken)` — checks `_poisonGuard.ShouldQuarantine` and invokes `_settlementProcessor.QuarantinePoisonMessageAsync`.
   - `FinalizeBatchTransactionAsync(IBrokerTransactionContext transaction, bool shouldRollbackOuter, IReadOnlyList<(Guid Handle, long Seq)> committedMessageKeys)` — rolls back outer transaction or commits and clears poison-guard entries.
4. Decompose **`ProcessApplicationMessageAsync`**:
   - `ExpectsResponse(MessageEnvelope? parsedEnvelope)`
   - `CreateOutboundDelivery(string deliveryId, ReceivedBrokerMessage message, int redeliveryAttempt, DateTimeOffset initialLeaseExpiry, bool expectsResponse)`
   - `LogIfSlowConsumer(EndpointTopologyModel endpoint, string deliveryId, DeliverySettlement settlement, long deliveryStartedTimestamp)`
5. Preserve exact `sb_msg_i` savepoint creation strictly before `MarkDelivered()`, `TryReclaimOne()` on `SendDeliveryAsync` failure, `deliverySent` poison-guard failure attribution, and `HandleWorkerOutageAsync` backoff behavior.

---

## Step 3: Decompose [`TopologyProvisioner.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs) & Hoist Constants

1. Hoist all catalog-check SQL queries and SQL parameter-length constants to `private const` in `PascalCase` at the top of `TopologyProvisioner`:
   - `private const int MaxIdentifierLength = 128;`
   - `private const int MaxLockResourceLength = 255;`
   - `private const int MaxUriParameterLength = 256;`
   - `private const int MaxDescriptionLength = 256;`
   - `private const int MaxLibraryVersionLength = 64;`
   - `private const string SchemaExistsSql = "SELECT 1 FROM sys.schemas WHERE name = @Name;";`
   - `private const string MessageTypeExistsSql = "SELECT 1 FROM sys.service_message_types WHERE name = @Name;";`
   - `private const string ContractExistsSql = "SELECT 1 FROM sys.service_contracts WHERE name = @Name;";`
   - `private const string TableExistsSql = "SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = @Name;";` (shared by both `ValidateOnlyAsync` and `AutoCreateAsync`)
   - `private const string QueueExistsSql = "SELECT 1 FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id WHERE s.name = @Schema AND q.name = @Name;";`
   - `private const string ServiceExistsSql = "SELECT 1 FROM sys.services WHERE name = @Name;";`
   - Update `AcquireProvisioningLockAsync`, `UpsertSchemaVersionAsync`, `ExistsAsync`, and `SchemaObjectExistsAsync` to reference these constants instead of inline numeric literals.
2. Decompose **`ValidateOnlyAsync`**:
   - `ValidateRequiredObjectsAsync(SqlConnection connection, ITopologyModel model, List<string> missing, CancellationToken cancellationToken)` — validates schema, message types, contracts, tables (returning `bool schemaVersionsTableExists`), queues, and services in the exact original order.
   - `CollectMissingNamedObjectsAsync(SqlConnection connection, IEnumerable<string> names, string sql, string objectLabel, List<string> missing, CancellationToken cancellationToken)` — eliminates repeated `ExistsAsync` loops for message types, contracts, and services.
   - `ValidateMetadataTablesAsync(SqlConnection connection, ITopologyModel model, List<string> missing, CancellationToken cancellationToken)` — returns `bool schemaVersionsTableExists`.
   - `ValidateQueuesAsync(SqlConnection connection, ITopologyModel model, List<string> missing, CancellationToken cancellationToken)`
   - `ValidateAppliedSchemaVersionAsync(SqlConnection connection, ITopologyModel model, List<string> missing, CancellationToken cancellationToken)` — returns `int? appliedVersion`.
3. Decompose **`AutoCreateAsync`**:
   - `VerifyExistingSchemaCompatibilityAsync(SqlConnection connection, SqlTransaction transaction, string schemaName, CancellationToken cancellationToken)`
   - `ExecuteProvisioningDdlAsync(SqlConnection connection, SqlTransaction transaction, ITopologyModel model, CancellationToken cancellationToken)`
   - `PurgeBrokerStateTablesAsync(SqlConnection connection, SqlTransaction transaction, string schemaName, CancellationToken cancellationToken)`
   - `SafeRollbackAsync(SqlTransaction transaction)`
4. Preserve exact missing-object string formats (`SCHEMA:[...]`, `MESSAGE TYPE:[...]`, `CONTRACT:[...]`, `TABLE:[...].[...]`, `QUEUE:[...].[...]`, `SERVICE:[...]`, `SCHEMA VERSION:...`), `IncompatibleSchemaVersionException`, and `sp_getapplock` semantics.

---

## Step 4: Expand Tests & Run Wave 2 Verification Gate

1. Expand `src/ServiceBroker.Net.Tests/Unit/ServiceComplexityAndManagementApiUnitTests.cs` with Wave 2 tests:
   - **`PendingDelivery` deterministic tests (`FakeTimeProvider`):**
     - Immediate expiry when `utcNow >= leaseExpiresAt` returns `SettlementKind.LeaseExpired` without waiting.
     - Concurrent `TryExtendLease` extends past the initial deadline and clamps cleanly at `maxLeaseExpiry`.
     - ACK arriving before expiry wins over timeout race.
     - `abortToken` cancellation settles with `SettlementKind.Abandoned`.
   - **`EndpointReceiveWorker` unit tests:**
     - Same-batch duplicate `EndDialog`/`Error` skipping & deduplication.
     - Poison-message quarantine commits batch and records poison quarantine metric/guard clearing.
     - Slow-consumer warning logged when elapsed `>= SlowConsumerWarningThreshold` on ACK/NACK.
     - Unused credits returned accurately on empty or system-message-only batches.
   - **Structural regression tests:**
     - `ManagementApiEndpoints.cs` contains zero `new { error =` ad-hoc error payloads and attaches `ManagementApiExceptionFilter` on `/api/v1`.
     - `PendingDelivery.cs` centralizes lease checking in `TryGetRemainingLeaseOrExpire` with a single `lock (_leaseLock)` inside the wait path (2 total locks including `TryExtendLease`).
     - `TopologyProvisioner.cs` hoists `TableExistsSql` and parameter-length constants at the top of the class.
2. Run Wave 2 deterministic gate sequentially:
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
