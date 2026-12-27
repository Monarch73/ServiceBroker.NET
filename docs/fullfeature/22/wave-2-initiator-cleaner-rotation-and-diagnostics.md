# Wave 2 — T-SQL Initiator Cleaner, Rotation, Management API & Diagnostics

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`)
- **Primary Acceptance Criteria:** `AC-10`, `AC-11`, `AC-12`, `AC-13`

---

## 1. Goal

Implement the SQL persistence store and background cleaner/rotator for `[sb].[q_tsql_initiator]` and `[sb].[TSqlDialogPool]`, retire T-SQL dialogs cleanly on temporary endpoint teardown, record T-SQL observability metrics, exclude `q_tsql_initiator` from discovered user endpoints, surface `TSqlInitiatorQueueDepth` and `?sqlProducerRole=`, and harden `ArchitectureGuardTests`.

---

## 2. Files to Create

*(One top-level type per file, file-scoped namespace matching folder, pure LF.)*

1. **`src/ServiceBroker.Net.Service/Persistence/TSqlExpiredDialogSlot.cs`:**
   ```csharp
   namespace ServiceBroker.Net.Service.Persistence;

   internal sealed record TSqlExpiredDialogSlot(
       string TargetService,
       int SlotIndex,
       Guid ConversationHandle);
   ```
2. **`src/ServiceBroker.Net.Service/Persistence/ITSqlDialogPoolStore.cs`:**
   - `Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default);`
   - `Task<IReadOnlyList<TSqlExpiredDialogSlot>> ListExpiredSlotsAsync(string schemaName, DateTime utcNow, int maxBatchSize, CancellationToken cancellationToken = default);`
   - `Task<Guid?> ReplaceExpiredSlotAsync(IBrokerTransactionContext transaction, string schemaName, string targetService, int slotIndex, Guid expectedOldHandle, Guid newHandle, DateTime createdAtUtc, DateTime expiresAtUtc, CancellationToken cancellationToken = default);`
   - `Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default);`
3. **`src/ServiceBroker.Net.Service/Persistence/SqlTSqlDialogPoolStore.cs`:**
   - Parameterized `Microsoft.Data.SqlClient` implementation using `SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TSqlDialogPoolTableName)`.
   - Zero `END CONVERSATION WITH CLEANUP`.
4. **`src/ServiceBroker.Net.Service/Broker/TSqlInitiatorCleanerWorker.cs`:**
   - `public sealed partial class TSqlInitiatorCleanerWorker : BackgroundService`
   - Runs `SqlQueueReceiveLoop.RunAsync` on `model.TSqlInitiatorQueueName`:
     - Handles `EndDialog` and `Error` via `ServiceBrokerSystemMessageHandler.TryHandleAsync`, deleting matching closed/errored handles from `[sb].[TSqlDialogPool]` and recording `ServiceBrokerMetrics.RecordTSqlDialogCleaned()` post-commit.
     - On a bounded `TimeProvider`-gated interval (default `60s`, or `Math.Min(60s, MaxDialogAge / 2)` for deterministic testing), executes `RotateExpiredDialogsAsync(model, stoppingToken)`:
       - Queries up to `32` expired slots via `_store.ListExpiredSlotsAsync`.
       - **Tx 1 (Autonomous):** opens fresh dialog `@newHandle` from `model.TSqlInitiatorServiceUri` to `slot.TargetService` on `model.MessagingContractUri`, calls `_store.ReplaceExpiredSlotAsync(...)`. If concurrent replacement returned `null`, closes `@newHandle` cleanly inside Tx 1.
       - **Tx 2 (Autonomous, post-commit):** if old handle was replaced, calls `_transport.TryEndConversationIgnoringDialogErrorsAsync(tx, oldHandle, ct)` (bounded 5s timeout unlinked from caller token), records `ServiceBrokerMetrics.RecordTSqlDialogRotated()`, logs `EventId 4015`.
   - Zero `WITH CLEANUP`, zero ASP.NET Core / gRPC imports.

---

## 3. Files to Modify

5. **`src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`:**
   - Add `TSqlInitiatorCleanerTransientOutage = 4013`
   - Add `TSqlInitiatorCleanerConnectivityRecovered = 4014`
   - Add `TSqlDialogPoolRotated = 4015`
6. **`src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs`:**
   - Inject optional `ITSqlDialogPoolStore? tsqlDialogPoolStore = null` (keeps existing constructor call sites source-compatible).
   - Inside `RetireTargetServiceAsync`, when `_tsqlDialogPoolStore is not null`, also call `_tsqlDialogPoolStore.DeleteByTargetAndReturnHandlesAsync(schemaName, targetServiceUri, cancellationToken)` and add those handles to `handlesToClose` so temporary endpoint teardown retires both broker and T-SQL dialogs cleanly in the same autonomous close batch.
7. **`src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs`:**
   - When an application message is dequeued and `parsedEnvelope?.Headers.TryGetValue(ServiceBrokerHeaders.Source, out string? src) == true && string.Equals(src, ServiceBrokerHeaders.Sources.TSql, StringComparison.OrdinalIgnoreCase)`, call `ServiceBrokerMetrics.RecordTSqlMessageReceived(endpoint.MetricEndpointName)`.
8. **`src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs`:**
   - Compute `long tsqlInitiatorQueueDepth = GetQueueRowCount(snapshot.QueueStats, model.TSqlInitiatorQueueName);` and pass `TSqlInitiatorQueueDepth: tsqlInitiatorQueueDepth` into `PipelineOverviewDto`.
   - In `IsDiscoveredUserEndpointQueue`: add `&& !string.Equals(queueName, model.TSqlInitiatorQueueName, StringComparison.OrdinalIgnoreCase)`.
9. **`src/ServiceBroker.Net.Service/Management/TopologyManagementService.cs` & `ManagementApiEndpoints.cs`:**
   - Update `TopologyManagementService.GenerateTopologyScript(string? grantRole = null, string? sqlProducerRole = null)` to pass `sqlProducerRoleName` to `TopologyScriptGenerator.GenerateProvisioningScript` and populate `TopologyScriptResponse.SqlProducerRole`.
   - Update `ManagementApiEndpoints.GetTopologyScript([FromQuery] string? grantRole, [FromQuery] string? sqlProducerRole, [FromServices] TopologyManagementService topology)`.
10. **`src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs`:**
    - Register `services.AddSingleton<ITSqlDialogPoolStore, SqlTSqlDialogPoolStore>();`
    - Register `services.AddHostedService<TSqlInitiatorCleanerWorker>();`
    - *(DI Lifetimes: `ITSqlDialogPoolStore` = `Singleton`, `TSqlInitiatorCleanerWorker` = `HostedService`/`Singleton`, zero captive dependencies.)*
11. **`src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs`:**
    - In `RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup`: assert `SqlTSqlDialogPoolStore.cs` and `TSqlInitiatorCleanerWorker.cs` exist and are covered by the `WITH CLEANUP` scan.

---

## 4. Unit Tests (Wave 2)

1. **Create `src/ServiceBroker.Net.Tests/Unit/TSqlInitiatorCleanerWorkerTests.cs`:**
   - `EndDialog` and `Error` messages on `[sb].[q_tsql_initiator]` close the conversation cleanly (`END CONVERSATION`, zero `WITH CLEANUP`) and delete matching handle from `ITSqlDialogPoolStore`.
   - Expired `[sb].[TSqlDialogPool]` rows rotate cleanly via two-transaction handoff (opening fresh handle in Tx 1, closing old handle in Tx 2); concurrent race (`ReplaceExpiredSlotAsync` returns `null`) closes the unused new handle without leaking.
   - `DialogPoolManager.RetireTargetServiceAsync` also retires matching `[sb].[TSqlDialogPool]` handles.
2. **Update `PipelineDiagnostics` & `TopologyManagementService` unit tests:**
   - `q_tsql_initiator` is excluded from `Endpoints` and reported in `PipelineOverviewDto.TSqlInitiatorQueueDepth`.
   - `GET /api/v1/topology/script?grantRole=sb_service_runtime&sqlProducerRole=sb_sql_producer` returns both grant sections and sets `SqlProducerRole`.

---

## 5. Verification Gate (Wave 2)

```powershell
dotnet format ServiceBroker.Net.slnx --verify-no-changes
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit
```
