# Wave 2A: `ServiceBroker.Net.Service` Duplication & Constants Remediation

- **Execution Order:** Wave 2A of 4 (runs **sequentially after Wave 1**, before Wave 2B).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Wave 1 (`ServiceBroker.Net.Abstractions` constants) must be green. Read [`README.md`](./README.md) and [`wave-1-abstractions.md`](./wave-1-abstractions.md).

---

## User Decisions Enforced in This Wave

1. **Expose Management DLQ & operation caps on `ManagementOptions`:**
   - Add configurable properties on `ManagementOptions` with safe defaults and a new `ManagementOptionsValidator` wired to `.ValidateOnStart()`.
2. **Remove `IDisposable` from `DeadLetterRouter`:**
   - Require `DialogPoolManager`, delete the dead `_dlqHandles`/`_dlqLocks`/`GetOrCreateDlqDialogAsync` fallback path, remove `: IDisposable` and `Dispose()` from `DeadLetterRouter`, and update the affected test sites in `ServiceBroker.Net.Tests`.

---

## Part 1: Service Constants, EventIds, SQL Error Numbers & Additive Options

### 1.1 New Central Constant Types (One Top-Level Type per File, File-Scoped Namespace)

1. **`src/ServiceBroker.Net.Service/Infrastructure/SqlErrorNumbers.cs`** (`internal static class`)
   - `InvalidObjectName = 208`
   - `ObjectPermissionDenied = 229`
   - `UserPermissionDenied = 297`
   - `ViewStatePermissionDenied = 300`
   - `DeadlockVictim = 1205`
   - `DialogClosed = 8426`
   - `DialogErrored = 8429`
   - `DialogNotFound = 8462`
   - `QueueDisabled = 9617`
   - `DialogLifetimeExpired = -8494`
   - Add `SqlTransientErrorDetector.IsPermissionDenied(SqlException)` checking `297`, `300`, `229`, and alias `SqlTransientErrorDetector.DeadlockErrorNumber` / `QueueDisabledErrorNumber` to `SqlErrorNumbers`.
   - Replace raw SQL error literals across `ServiceBrokerHealthCheck`, `ServiceBrokerManagementService`, `ManagementApiEndpoints`, `ReplyEndpointManager`, and `SqlTransientErrorDetector`.

2. **`src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`** (`internal static class`)
   - Centralize all `[LoggerMessage]` `EventId` constants.
   - **MUST preserve** test-asserted IDs (`1001`, `1002`, `1004`, `5001`) and all existing non-colliding IDs (`1001–1013`, `2002–2004`, `3001–3002`, `5001–5002`).
   - **De-collide `4001`/`4002`:**
     - `EndpointReceiveCoordinator`: keep `4001` / `4002`
     - `DelayedRetryWorker`: `4003` / `4004`
     - `InitiatorBusCleanerWorker`: `4005` / `4006`
     - `ReplyEndpointManager`: `4007` / `4008`
     - `DialogPoolManager` (`NEW_BROKER` detected, previously colliding on `4001`): `4010`

3. **`src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs`** (`internal static class`)
   - `DefaultHttpPort = 5000`, `DefaultGrpcPort = 5001`
   - Config section/key constants (`"ServiceBroker"`, `"ServiceBroker:HttpPort"`, `"ServiceBroker:GrpcPort"`, `"ServiceBroker:Management"`, `"ServiceBroker:HealthCheck"`, `"ASPNETCORE_URLS"`, `"URLS"`)
   - `MinDialogPoolSize = 1`, `MaxDialogPoolSize = 256`
   - `MinMulticastBatchSize = 1`, `MaxMulticastBatchSize = 256`
   - `MinReceiveWaitTimeoutMs = 500`, `MaxReceiveWaitTimeoutMs = 10_000`
   - `DefaultMaxBatchPayloadBytes = 16 * 1024 * 1024`
   - `GrpcFramingOverheadBytes = 256 * 1024`
   - `DefaultRequestTimeout = TimeSpan.FromSeconds(30)`
   - `DefaultSystemWorkerReceiveBatchSize = 10`
   - `DefaultPoisonRollbackThreshold = 3`
   - `DefaultMaxClientCreditsPerStream = 256`
   - Management defaults:
     - `DefaultDeadLetterPeekCount = 50`
     - `MaxDeadLetterPeekCount = 500`
     - `MaxDeadLetterReplayCount = 500`
     - `MaxDeadLetterPurgeCount = 5_000`
     - `MaxDialogCleanupCount = 500`
     - `MaxTransmissionQueueErrorsCount = 50`

### 1.2 Additive Configurable Properties on `SqlServerTransportOptions` & Validator Updates

- In **`src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs`** (additive with defaults from `ServiceBrokerServiceDefaults`):
  - `DefaultRequestTimeout` (default `30s`) — wired into `BrokerGrpcService.cs:236`
  - `SystemWorkerReceiveBatchSize` (default `10`) — wired into `DelayedRetryWorker`, `InitiatorBusCleanerWorker`, `ReplyEndpointManager`
  - `DefaultPoisonRollbackThreshold` (default `3`) — wired into `EndpointReceiveCoordinator.cs:469`
  - `MaxClientCreditsPerStream` (default `256`) — wired into `EndpointReceiveCoordinator.cs:162`
- In **`src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptionsValidator.cs`**:
  - Validate `DefaultRequestTimeout > TimeSpan.Zero`, `SystemWorkerReceiveBatchSize` in `1..SqlServiceBrokerTransport.MaxReceiveBatchSize`, `DefaultPoisonRollbackThreshold` in `PoisonMessageGuard.MinRollbackThreshold..PoisonMessageGuard.MaxRollbackThreshold` (`1..4`), and `MaxClientCreditsPerStream >= 1`.

### 1.3 Additive Configurable Properties on `ManagementOptions` & New Validator (User Decision #1)

- In **`src/ServiceBroker.Net.Service/Configuration/ManagementOptions.cs`** (additive with defaults from `ServiceBrokerServiceDefaults`):
  - `DefaultDeadLetterPeekCount` (default `50`)
  - `MaxDeadLetterPeekCount` (default `500`)
  - `MaxDeadLetterReplayCount` (default `500`)
  - `MaxDeadLetterPurgeCount` (default `5_000`)
  - `MaxDialogCleanupCount` (default `500`)
  - `MaxTransmissionQueueErrorsCount` (default `50`)
- Create **`src/ServiceBroker.Net.Service/Configuration/ManagementOptionsValidator.cs`** (`IValidateOptions<ManagementOptions>`):
  - Validate all six properties are `>= 1` and `DefaultDeadLetterPeekCount <= MaxDeadLetterPeekCount`.
  - Register `ManagementOptionsValidator` in `ServiceBrokerServiceExtensions.cs` (and verify `Program.cs` uses it via `.ValidateOnStart()`).
- Wire into **`ServiceBrokerManagementService.cs`** (replacing `50`, `500`, `5_000`, `50` at lines 283/287, 351, 474, 573, 953) and **`ManagementApiEndpoints.cs`** (line 89: pass `maxCount` / `DefaultDeadLetterPeekCount` from `IOptions<ManagementOptions>`, e.g., `PeekDeadLettersAsync(string endpointName, int? maxCount = null, ...)` or resolving `IOptions<ManagementOptions>`).

### 1.4 Hoist Misplaced Constants & Top-of-Type `private const` / `private static readonly` Fields

- **Hoist all 6 misplaced constants:**
  - `Grpc/BrokerGrpcService.cs:315`: replace local `const int maxFaultMessageLength = 2_048;` by moving fault-envelope building into `RequestFaultEnvelopeFactory` using `FaultMetadata.MaxFaultMessageLength`.
  - `Topology/TopologyModel.cs:212`: hoist `const string retryQueueName = "q_retry";` to top of `TopologyModel` as `public const string DefaultRetryQueueName = "q_retry";`.
  - `Topology/TopologyProvisioner.cs:103, 357`: hoist `sql` and `lockSql` to top of `TopologyProvisioner` as `ProbeReadinessSql` and `AcquireProvisioningLockSql`.
  - `Transport/SqlServiceBrokerTransport.cs:270`: hoist `sql` to top of `SqlServiceBrokerTransport` as `BeginConversationTimerSql`.
  - `WebUi/MonitoringWebUiEndpoints.cs:41`: hoist `WebUiHtml` above `MapServiceBrokerWebUi` at the top of `MonitoringWebUiEndpoints`.
- **Replace scattered magic literals with top-of-type `private const`/`private static readonly` fields (and reuse Wave 1 `Abstractions` constants):**
  - `Broker/BrokerEngine.cs`: `MaxServiceInstanceIdLength = 48` (L68).
  - `Broker/DialogPoolManager.cs`: `ActiveDialogState = 1` (L302, L358, L368).
  - `Broker/DelayedRetryScheduler.cs`: `MinDelaySeconds = 1`, `CurrentDatabaseBrokerInstance = "CURRENT DATABASE"`, reuse `ServiceBrokerDiagnostics`.
  - `Broker/EndpointReceiveCoordinator.cs`: `SavepointNamePrefix = "sb_msg_"`, reuse `MessageEnvelope.CurrentVersion`, `ServiceBrokerHeaders.MessageKinds`, `ServiceBrokerDiagnostics`.
  - `Broker/PartitionKeyHasher.cs`: `StackAllocByteThreshold = 256`.
  - `Broker/PoisonMessageGuard.cs`: `public const int MinRollbackThreshold = 1;`, `DefaultRollbackThreshold = 3;`, `MaxRollbackThreshold = 4;`, `private const int InitialMapCapacity = 256;`.
  - `Broker/ReplyEndpointManager.cs`: `RequestFaultMessageTypeUrn = RequestFaultPayload.MessageTypeUrn` (keep existing field name/accessibility for `Review3ServiceFixesUnitTests.cs:279`), `MinRequestDialogLifetimeSeconds = 2`, `RequestDialogLifetimeGraceSeconds = 5`, `DynamicReplySlugLength = 12`, reuse `ServiceBrokerHeaders.MessageKinds`.
  - `Broker/DeadLetterRouter.cs`: `MaxJsonDepth = 64`, reuse `FaultMetadata.MaxFaultMessageLength` & `DeadLetterEnvelope.CurrentVersion`.
  - `Health/ServiceBrokerHealthCheck.cs`: `DataKeys` constants (`L54-59, 72, 83, 122, 128, 139-140, 155, 166, 193`).
  - `Health/ServiceBrokerHealthCheckExtensions.cs`: `DefaultHealthCheckName = "servicebroker-service"`, `LivenessPath = "/health/live"`, `ReadinessPath = "/health/ready"`, reuse `SystemTextJsonMessageSerializer.DefaultContentType`.
  - `Infrastructure/ConnectionPoolGuard.cs`: `PoolUtilizationWarningRatio = 0.7`, reuse `ServiceBrokerServiceDefaults`.
  - `Infrastructure/SqlConnectionFactory.cs`: placeholder/description string constants (`L55, 87, 97, 103-104`).
  - `Infrastructure/SqlIdentifierValidator.cs`: `MaxBracketIdentifierLength = 256`.
  - `Infrastructure/SqlTransientErrorDetector.cs`: `DeadlockMinBackoffMs = 50.0`, `DeadlockBackoffJitterRangeMs = 450.0`, `MaxBackoffExponent = 20`.
  - `Management/ManagementApiEndpoints.cs`: `ApiRoutePrefix = "/api/v1"`, `ApiTag = "ServiceBroker Management"`.
  - `Management/ServiceBrokerManagementService.cs`: `ReplayScanMultiplier = 4`, `MaxReplayScanCount = 2_000`, `DeadLetterPurgeBatchSize = 64`, `MaxDialogLifetimeSeconds = int.MaxValue`, `DefaultLifetimeDetectionHorizonYears = 50`, `SqlMinValidSecurityTimestamp = "1900-01-02"`, `SqlMaxDateTimeLiteral = "9999-12-31"`, `SensitiveHeaderExactNames`, `SensitiveHeaderSubstrings`, reuse `SensitiveDataRedactor.RedactedPlaceholder`.
  - `ServiceBrokerServiceExtensions.cs`: reuse `ServiceBrokerServiceDefaults.GrpcFramingOverheadBytes` and `GrpcServicePathPrefix = "/servicebroker.v1.BrokerService"`.
  - `Topology/TopologyProvisioner.cs`: `ProvisioningLockResourcePrefix = "ServiceBroker.Net:Provisioning:"`, reuse `TopologyModel.LibraryVersion` (`"2.0.0"`) and `TopologyModel.InitialSchemaDescription`.
  - `Topology/TopologyScriptGenerator.cs`: `ProvisioningScriptInitialCapacity = 4096`, `GrantScriptInitialCapacity = 1024`, reuse `TopologyModel.LibraryVersion` & DDL keywords.
  - `Transport/SavepointTransactionManager.cs`: `ActiveCommittableXactState = 1`, `DoomedXactState = -1`.
  - `Transport/ServiceBrokerErrorXmlParser.cs`: `EmptyErrorPayloadDescription`, `CodeElementName`, `DescriptionElementName`.
  - `Transport/SqlServiceBrokerTransport.cs`: `BeginDialogSqlInitialCapacity = 256`, `MinReceiveCommandTimeoutSeconds = 30`, `ReceiveCommandTimeoutGraceSeconds = 30`, `InitialReceiveListCapacityCap = 16`.
  - `WebUi/MonitoringWebUiEndpoints.cs`: `RootPath = "/"`, `HtmlContentType = "text/html; charset=utf-8"`, security header name/value constants.
  - `Program.cs`: reuse `ServiceBrokerServiceDefaults` port and config key constants.

---

## Part 2: Service Major #5 Logic Deduplication (5 Extractions)

### 2.1 `Broker/RequestFaultEnvelopeFactory.cs` (Also Resolves `docs/todo3.md` Minor #9)
- Unify `EndpointReceiveCoordinator.cs:976-1018` and `BrokerGrpcService.cs:313-357`.
- Always apply default fallback strings (`InvalidOperationException` / `"The remote consumer failed to process the request."`), `SensitiveDataRedactor.ScrubSecrets(...)`, and truncation to `FaultMetadata.MaxFaultMessageLength` (`2_048`) so oversized fault messages never fail `ValidateEnvelope`.
- Use `MessageEnvelope.CurrentVersion`, `RequestFaultPayload.MessageTypeUrn`, and `ServiceBrokerHeaders.MessageKinds.Fault`.
- Keep `BrokerGrpcService.CreateRequestFaultResult` delegating to `RequestFaultEnvelopeFactory` (preserving `Review3ServiceFixesUnitTests.cs:276`).

### 2.2 `Broker/SqlQueueReceiveLoop.cs` (Composition, Not Inheritance)
- Consolidate the ~80-line reconnect / `ReadCommitted` transaction / `ReceiveBatchAsync` / `SqlConnection.ClearPool` / backoff / recovery loop across:
  - `DelayedRetryWorker.cs:63-172`
  - `InitiatorBusCleanerWorker.cs:57-153`
  - `ReplyEndpointManager.cs:428-602`
- **Use composition** (`internal static class SqlQueueReceiveLoop`) rather than a `BackgroundService` base class so `ReplyEndpointManager` keeps its lazy/eager `IHostedService` lifecycle.
- **Critical invariant:** Batch handler delegates must support queuing/returning `postCommitActions` executed **strictly after `transaction.CommitAsync` succeeds** so `ReplyEndpointManager` never resolves `TaskCompletionSource`s before SQL commit.
- Preserve per-batch `endedHandles` tracking, optional `queueName` log context, and distinct `ServiceBrokerLogEventIds` per worker.

### 2.3 `Infrastructure/SqlBrokerCatalogReader.cs`
- Consolidate `sys.databases`, `sys.service_queues`, `sys.partitions`, and `sys.transmission_queue` queries + `SqlTransientErrorDetector.IsPermissionDenied` fallback handling duplicated between `ServiceBrokerHealthCheck.cs:200-291` and `ServiceBrokerManagementService.cs:787-982`.
- **Critical invariant:** Preserve `ServiceBrokerHealthCheck`'s exact queue status query (no `sys.partitions` join, no catch—returning 0 rows under least-privilege so `9617` runtime flag is not cleared, `Review3ServiceFixesIntegrationTests.cs:677`) and `null` returns on permission denial for DLQ depth and transmission queue stats.

### 2.4 Canonical Naming & Parsing on `Topology/TopologyModel.cs`
- Add canonical constants at top of `TopologyModel`:
  - `DefaultSchemaName = "sb"`, `DefaultServicePrefix = "//servicebroker.net"`, `DefaultBrokerServiceName = "broker"`, `LibraryVersion = "2.0.0"`, `InitialSchemaDescription = "Initial ServiceBroker.NET v2.0 topology"`
  - `QueuePrefix = "q_"`, `DeadLetterQueueSuffix = "_dlq"`, `ReplyQueuePrefix = "q_reply_"`, `DefaultRetryQueueName = "q_retry"`, `ServicesPathSegment = "/services/"`, `DeadLetterServiceSuffix = "/dlq"`
  - DDL/contract constants (`"NONE"`, `"EMPTY"`, `"WELL_FORMED_XML"`, `"ANY"`, `"INITIATOR"`, `"TARGET"`)
- Add static factory & parser helpers (`FormatEndpointQueueName`, `FormatEndpointDeadLetterQueueName`, `FormatEndpointServiceUri`, `FormatEndpointDeadLetterServiceUri`, `FormatReplyQueueName`, `FormatReplyServiceUri`, `FormatBusQueueName`, `FormatBusServiceUri`, `BuildEndpointModel`, `IsDeadLetterQueueName`, `IsReplyQueueName`, `ExtractEndpointNameFromServiceOrQueue`, `TryExtractEndpointSlugFromServiceUri`).
- Replace manual string reconstructions in `BrokerEngine`, `ReplyEndpointManager`, `DialogPoolManager`, `ServiceBrokerHealthCheck`, `ServiceBrokerManagementService`, `TopologyScriptGenerator`, `SqlServerTransportOptions`, and `TopologyOptions`.
- Keep `ServiceBrokerManagementService.ExtractEndpointNameFromServiceOrQueue` forwarding to `TopologyModel` (used by `MinorItemsRegressionUnitTests.cs:127-139`).

### 2.5 Pooled-Dialog Send-with-Recovery, `DeadLetterRouter` Cleanup (User Decision #2), & `BrokerEngine` Batch Helper
- Add `DialogPoolManager.SendWithRecoveryAsync(...)` unifying `AcquireSlotAsync -> SendAsync -> IncrementMessageCount -> catch IsDialogStateError -> RecoverBrokenSlotAsync -> SendAsync -> IncrementMessageCount`, and call it from both `BrokerEngine.SendOnTransactionAsync` (`L251-275`) and `DeadLetterRouter.SendRawToDlqDialogAsync` (`L156-198`).
- In **`DeadLetterRouter`**:
  - Require non-null `DialogPoolManager`.
  - Delete `_dlqHandles`, `_dlqLocks`, `GetOrCreateDlqDialogAsync`.
  - **Remove `: IDisposable` and `Dispose()`** (User Decision #2).
- **Mandatory test updates for `DeadLetterRouter` in `src/ServiceBroker.Net.Tests`:**
  - Pass a `DialogPoolManager` instance at the 4 sites currently omitting it:
    - `Integration/Review3ServiceFixesIntegrationTests.cs:511` & `:681`
    - `Unit/Phase10ObservabilityUnitTests.cs:335` (`dialogPool` already in scope at L329)
    - `Unit/Phase11ManagementAndTestBenchUnitTests.cs:256` (`dialogPool` already in scope at L250)
  - Remove `using` / `IDisposable[]` usage across all 9 sites:
    - `Integration/Review3ServiceFixesIntegrationTests.cs:284, 511, 558, 681, 723, 773, 794`
    - `Unit/Phase10ObservabilityUnitTests.cs:335`
    - `Unit/Phase11ManagementAndTestBenchUnitTests.cs:279`
- In **`BrokerEngine`**:
  - Extract `ExecuteBatchInTransactionAsync<TItem>` unifying `SendBatchAsync` and `PublishBatchAsync` (`L342-435`).
  - **MUST preserve** private field names `_initialized` and `_registeredEndpoints` (reflected by `ServiceEngineMajorUnitTests.cs:61, 71`).
  - **MUST keep** `CleanupOrphanedDialogsAsync` (`WITH CLEANUP`) in `ServiceBrokerManagementService.cs` (`ArchitectureGuardTests.cs:130`).

---

## Verification Gate (End of Wave 2A)

1. Add `src/ServiceBroker.Net.Tests/Unit/ServiceDuplicationAndConstantsUnitTests.cs` covering:
   - `RequestFaultEnvelopeFactory` secret scrubbing + `2_048`-char truncation parity across coordinator and gRPC paths
   - `SqlQueueReceiveLoop` post-commit callback ordering and backoff behavior
   - `TopologyModel` naming/parsing helpers
   - `SqlServerTransportOptionsValidator` & `ManagementOptionsValidator` defaults and boundary validation
   - Non-colliding `ServiceBrokerLogEventIds` check (no duplicate EventIds in `4000` range)
2. Run `dotnet format --verify-no-changes`, `dotnet build --no-restore` (zero warnings), and `dotnet test --no-build --filter "TestCategory=Unit"`.
