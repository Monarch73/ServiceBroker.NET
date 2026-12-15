# Wave 2: Decouple `Broker/`, `Grpc/` & `Management/` from `Microsoft.Data.SqlClient` and `SqlBrokerTransactionContext.Wrap`

- **Execution Order:** Wave 2 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`, after Wave 1 gate passes).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Service` **Major #2** (`Microsoft.Data.SqlClient` / `SqlException` / `SqlBrokerTransactionContext.Wrap` leakage across `Broker/`, `Grpc/`, and `Management/`), **Minor #4** partial (`SqlTransientErrorDetector` 4x duplicated `SqlError` loops), and **Minor #5** partial (unused `using ServiceBroker.Net.Service.Persistence;` in `DialogMaintenanceService.cs`).
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-service-namespace-dag-and-defaults.md`](./wave-1-service-namespace-dag-and-defaults.md), and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Consolidate `SqlTransientErrorDetector` & Add Transport-Neutral Error Classification (*Major #2 + Minor #4*)

1. **Create `src/ServiceBroker.Net.Service/Infrastructure/ISqlErrorCodeProvider.cs`** (one top-level type, LF):
   - `internal interface ISqlErrorCodeProvider { int SqlErrorNumber { get; } }`
   - Lets unit tests exercise SQL error handling (8426 dialog state, 1205 deadlock, 9617 queue disabled, 208 invalid object, 229 permission denied, -2 transient) cleanly without reflection or `Microsoft.Data.SqlClient` dependencies; production code continues throwing real `SqlException`.
2. **Refactor [`SqlTransientErrorDetector.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/SqlTransientErrorDetector.cs):**
   - Collapse all 4 duplicated `foreach (SqlError error in exception.Errors)` loops (`IsPermissionDenied`, `IsDialogStateError`, `IsTransient`, `IsDeadlock`) into a single private helper (`MatchesSqlErrorNumber`).
   - Keep ALL existing `SqlException` overloads intact for compatibility (delegating to `MatchesSqlErrorNumber`).
   - Add / update `Exception`-accepting classifiers handling both `SqlException` (checking primary `.Number` and `.Errors`) and `ISqlErrorCodeProvider`:
     - `public static bool IsSqlException(Exception exception)`
     - `public static bool TryGetSqlErrorNumber(Exception exception, out int sqlErrorNumber)`
     - `public static bool IsTransient(Exception exception)`
     - `public static bool IsDeadlock(Exception exception)`
     - `public static bool IsQueueDisabled(Exception exception)` (`SqlErrorNumbers.QueueDisabled` = 9617)
     - `public static bool IsInvalidObjectName(Exception exception)` (`SqlErrorNumbers.InvalidObjectName` = 208)
     - `public static bool IsPermissionDenied(Exception exception)` (`IsPermissionDeniedErrorNumber`)
     - `public static bool IsDialogStateError(Exception exception)` (add null guard and route through unified helper)

---

## Step 2: Remove `Microsoft.Data.SqlClient` & `SqlException` from `Broker/`, `Grpc/` & `ManagementApiEndpoints`

Remove `using Microsoft.Data.SqlClient;` and replace `SqlException` catches/type checks with `SqlTransientErrorDetector` predicates in all 10 files:

1. [`Broker/DelayedRetryWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs#L1-L158): `L78` → `when (stoppingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))`; `L158` → `catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))`.
2. [`Broker/DialogPoolManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs#L2-L395): `L273`, `L395` → `catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))`.
3. [`Broker/MulticastPublishEndpoint.cs`](../../../src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs#L1-L129): `L129` → `catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))`.
4. [`Broker/InitiatorBusCleanerWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/InitiatorBusCleanerWorker.cs#L1-L69): `L69` → `when (stoppingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))`.
5. [`Broker/MessageSettlementProcessor.cs`](../../../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs#L1-L422): `L410`, `L422` → `catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))`.
6. [`Broker/ReplyEndpointManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs#L3-L518): `L473`, `L514` → `IsDialogStateError(ex)`; `L518` → `catch (Exception ex) when (ex is InvalidOperationException || SqlTransientErrorDetector.IsSqlException(ex))`.
7. [`Broker/EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs#L3-L533):
   - `L163`, `L284`: `when (stopAcceptingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))`.
   - `L501–509`: `catch (Exception ex) when (SqlTransientErrorDetector.TryGetSqlErrorNumber(ex, out int sqlErrorNumber))` preserving unconditional `RecordFailure(..., isDeadlock: SqlTransientErrorDetector.IsDeadlock(ex), $"SQL error {sqlErrorNumber}: {ex.Message}")` and `throw;`.
   - `L532–533`: use `SqlTransientErrorDetector.IsQueueDisabled(ex)` and `SqlTransientErrorDetector.IsDeadlock(ex)`.
8. [`Broker/SqlQueueReceiveLoop.cs`](../../../src/ServiceBroker.Net.Service/Broker/SqlQueueReceiveLoop.cs#L1-L137): `L131` → `when (stoppingToken.IsCancellationRequested && SqlTransientErrorDetector.IsSqlException(ex))`; `L137` → `SqlTransientErrorDetector.IsDeadlock(ex)`.
9. [`Grpc/BrokerGrpcService.cs`](../../../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs#L4-L328): `L327–328` → `Exception transientEx when SqlTransientErrorDetector.IsTransient(transientEx)`.
10. [`Management/ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs#L2-L274): replace 7 `catch (SqlException ex)` blocks with `catch (Exception ex) when (SqlTransientErrorDetector.IsSqlException(ex))` and change `MapSqlError(Exception ex, string contextTitle)` to check `SqlTransientErrorDetector.IsInvalidObjectName(ex)`.

---

## Step 3: Extract Management SQL & `SqlBrokerTransactionContext.Wrap` into `Persistence/` Stores

Create clean `Persistence/` store contracts & implementations matching [`SqlDialogPoolStore.cs`](../../../src/ServiceBroker.Net.Service/Persistence/SqlDialogPoolStore.cs) and [`SqlSubscriptionStore.cs`](../../../src/ServiceBroker.Net.Service/Persistence/SqlSubscriptionStore.cs) (1 top-level type per file, `RCS1060`, LF endings, registered as singletons in [`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs)):

1. **DLQ Store (`Persistence/DeadLetterQueueEntry.cs`, `Persistence/IDeadLetterQueueStore.cs`, `Persistence/SqlDeadLetterQueueStore.cs`):**
   - `public sealed record DeadLetterQueueEntry(Guid ConversationHandle, long MessageSequenceNumber, string MessageTypeName, byte[] MessageBody);`
   - `public interface IDeadLetterQueueStore` with `Task<IReadOnlyList<DeadLetterQueueEntry>> PeekAsync(string schemaName, string deadLetterQueueName, string deadLetterMessageTypeUri, int maxCount, CancellationToken cancellationToken = default);`.
   - `internal sealed class SqlDeadLetterQueueStore(IBrokerTransactionFactory transactionFactory) : IDeadLetterQueueStore` executes the non-destructive `SELECT TOP (@maxCount)` query inside `_transactionFactory.ExecuteAutonomousAsync(...)` using `SqlBrokerTransactionContext.Unwrap(tx)`.
   - Refactor [`Management/DeadLetterManagementService.cs`](../../../src/ServiceBroker.Net.Service/Management/DeadLetterManagementService.cs):
     - Replace `ISqlConnectionFactory` with `IBrokerTransactionFactory` + `IDeadLetterQueueStore`; remove `using System.Data;` and `using Microsoft.Data.SqlClient;`.
     - Update `PeekDeadLettersAsync` to delegate SQL querying to `_deadLetterQueueStore.PeekAsync(...)`.
     - Update `ReplayDeadLettersAsync` and `PurgeDeadLettersAsync` to open ONE transaction via `await using IBrokerTransactionContext txContext = await _transactionFactory.BeginTransactionAsync(cancellationToken)` with `try { ... await txContext.CommitAsync(...); } catch { await txContext.SafeRollbackAsync(); throw; }` — eliminating both `SqlBrokerTransactionContext.Wrap` calls while preserving exact single-transaction atomicity!

2. **Dialog Maintenance Store (`Persistence/IDialogMaintenanceStore.cs`, `Persistence/SqlDialogMaintenanceStore.cs`):**
   - `public interface IDialogMaintenanceStore` with `Task<IReadOnlyList<Guid>> CleanupStaleDialogsAsync(IBrokerTransactionContext transaction, string schemaName, string servicePrefix, int olderThanMinutes, int maxDialogs, CancellationToken cancellationToken = default);`.
   - `internal sealed class SqlDialogMaintenanceStore : IDialogMaintenanceStore` unwraps `SqlBrokerTransactionContext.Unwrap(transaction)`, queries stale `'ER','DI','DO'` handles via `sys.conversation_endpoints LEFT JOIN {dialogPoolTable}`, runs `END CONVERSATION @handle WITH CLEANUP;` (catching `SqlTransientErrorDetector.IsDialogStateError(ex)`), and returns cleaned `Guid` handles.
   - Refactor [`Management/DialogMaintenanceService.cs`](../../../src/ServiceBroker.Net.Service/Management/DialogMaintenanceService.cs):
     - Replace `ISqlConnectionFactory` with `IBrokerTransactionFactory` + `IDialogMaintenanceStore`; remove `using System.Data;`, `using System.Globalization;`, and `using Microsoft.Data.SqlClient;` (its existing `using ServiceBroker.Net.Service.Persistence;` on L10 becomes active — resolving **Minor #5**).
     - Enforce all 4 guardrails (`ReadOnlyMode`, `AllowAdministrativeDialogCleanup`, `ConfirmForce`, `OlderThanMinutes > 0`), open ONE `IBrokerTransactionContext`, call `_maintenanceStore.CleanupStaleDialogsAsync(txContext, ...)`, call `_dialogPool.InvalidateHandleAsync(model.SchemaName, handle, txContext, ...)` inside the **exact same transaction**, and commit with `SafeRollbackAsync` on failure.

3. **Broker Catalog Store (`Persistence/BrokerDiagnosticsCatalogSnapshot.cs`, `Persistence/IBrokerCatalogStore.cs`, `Persistence/SqlBrokerCatalogStore.cs`):**
   - `public sealed record BrokerDiagnosticsCatalogSnapshot(...)` (immutable snapshot for `IsBrokerEnabled`, `QueueStats`, `QueueServiceUris`, `ConversationStates`, `TransmissionErrors`).
   - `public interface IBrokerCatalogStore` with `string TargetDescription { get; }` and `Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(string schemaName, int maxTransmissionQueueErrors, CancellationToken cancellationToken = default);`.
   - `internal sealed class SqlBrokerCatalogStore(ISqlConnectionFactory connectionFactory) : IBrokerCatalogStore` opens one `SqlConnection` via `_connectionFactory` and runs the 5 `SqlBrokerCatalogReader` queries cleanly inside `Persistence/`.
   - Refactor [`Management/PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs):
     - Replace `ISqlConnectionFactory` + raw `SqlConnection` with `IBrokerCatalogStore` (keeping `TargetDescription` without needing `Microsoft.Data.SqlClient`).
     - Replace `catch (SqlException ex)` on L187 with `catch (Exception ex) when (SqlTransientErrorDetector.IsInvalidObjectName(ex) || SqlTransientErrorDetector.IsPermissionDenied(ex))`.
     - Remove `using Microsoft.Data.SqlClient;` — making `Broker/`, `Grpc/`, AND `Management/` **100% free** of `Microsoft.Data.SqlClient`!
   - Keep [`SqlBrokerTransactionContext.Wrap`](../../../src/ServiceBroker.Net.Service/Transport/SqlBrokerTransactionContext.cs) `internal static` for existing integration tests.

4. **DI Registration ([`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs)):**
   - Register singleton implementations: `IDeadLetterQueueStore -> SqlDeadLetterQueueStore`, `IDialogMaintenanceStore -> SqlDialogMaintenanceStore`, and `IBrokerCatalogStore -> SqlBrokerCatalogStore`.

---

## Step 4: Tests, Architecture Guards & Wave 2 Verification Gate

1. **Update `WITH CLEANUP` security allowlist ([`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs#L103-L152)):**
   - Update `RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup` (`L106, L131, L151`) from `DialogMaintenanceService.cs` to `SqlDialogMaintenanceStore.cs`.
2. **Update the 4 direct management constructor call sites in tests:**
   - [`Phase11ManagementAndTestBenchUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase11ManagementAndTestBenchUnitTests.cs#L261) (`L261`, `L271`)
   - [`Review3ServiceFixesIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Review3ServiceFixesIntegrationTests.cs#L286) (`L286`, `L555`)
3. **Add `BrokerGrpcAndManagement_ContainZeroSqlClientReferences` in [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs):**
   - Scan `src/ServiceBroker.Net.Service/Broker/`, `Grpc/`, and `Management/` for `Microsoft.Data.SqlClient`, `SqlException`, `SqlConnection`, `SqlTransaction`, `SqlCommand`, `SqlDataReader`, `SqlParameter`, `SqlBrokerTransactionContext`, `SqlBrokerTransactionFactory`, `SqlBrokerConnectionSession`, `SqlDeadLetterQueueStore`, `SqlDialogMaintenanceStore`, and `SqlBrokerCatalogStore`.
4. **Expand `src/ServiceBroker.Net.Tests/Unit/ServiceBoundariesAndSqlDecouplingUnitTests.cs` with Wave 2 tests:**
   - `SqlTransientErrorDetector`: `IsSqlException`, `TryGetSqlErrorNumber`, `IsTransient(Exception)`, `IsDeadlock(Exception)`, `IsQueueDisabled(Exception)`, `IsInvalidObjectName(Exception)`, `IsPermissionDenied(Exception)`, `IsDialogStateError(Exception)` across real `SqlException` (primary & secondary error), `ISqlErrorCodeProvider`, and non-SQL exceptions.
   - Pure in-memory unit tests for `DeadLetterManagementService` (`Peek`, `Replay`, `Purge` single-transaction commit + rollback atomicity without SQL Server) and `DialogMaintenanceService` (shared-transaction `CleanupStaleDialogsAsync` + `InvalidateHandleAsync` atomicity + rollback).
   - `BrokerGrpcService` transient SQL exception translation via `ISqlErrorCodeProvider` (verifying `StatusCode.Unavailable` + secret redaction).
5. **Run Wave 2 deterministic gate:**
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
