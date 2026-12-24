# Wave 2 — `PipelineOverviewDto`, Service Topology (Schema v2), Store, Scheduler Worker, gRPC & Management API / WebUI

## Goal

Evolve `PipelineOverviewDto` cleanly with positional scheduling metrics and implement the complete server-side native SQL Server `BEGIN CONVERSATION TIMER` scheduling engine inside `ServiceBroker.Net.Service`, preserving zero table polling (`ADR-001`), zero `WITH CLEANUP` (`ADR-003`), zero-DDL runtime parity (`NFR-009`), required non-null DI dependencies, and strict acyclic layered namespace DAGs (`ArchitectureGuardTests`).

---

## Part A — Clean `PipelineOverviewDto` Evolution (`ServiceBroker.Net.Abstractions`)

1. **`src/ServiceBroker.Net.Abstractions/Management/PipelineOverviewDto.cs` (edit):**
   - Add `long SchedulerQueueDepth` and `long PendingScheduledMessageCount` directly as positional primary constructor parameters immediately after `long BusQueueDepth` (no secondary `init` property workaround).
2. Update the 2 existing test call sites to pass the new positional parameters:
   - `src/ServiceBroker.Net.Tests/Unit/Review3TestBenchUnitTests.cs`
   - `src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs`

---

## Part B — Topology & Schema v2 (`ServiceBroker.Net.Service/Topology/`)

1. **`ITopologyModel.cs` (edit):**
   - Add `string SchedulerContractUri { get; }`, `string SchedulerQueueName { get; }`, `string SchedulerServiceUri { get; }`.
2. **`TopologyModel.cs` (edit):**
   - Bump `public const int CurrentSchemaVersion = 2;`.
   - Update `public const string LibraryVersion = "2.1.0";`.
   - Keep `InitialSchemaDescription` and add `public const string CurrentSchemaDescription = "ServiceBroker.NET v2.1 topology with native message scheduling";`.
   - Add `public const string ScheduledMessagesTableName = "ScheduledMessages";` and `public const string DefaultSchedulerQueueName = "q_scheduler";`.
   - Add private paths: `SchedulerContractPath = "/v1/contracts/scheduler"` and `SchedulerServicePath = "/services/system/scheduler"`.
   - Append `ScheduledMessagesTableName` to `FixedMetadataTables` (now 5 tables).
   - In `Build(TopologyOptions)`:
     - Add `schedulerContractUri` contract (`[new(controlUri, SentByInitiator)]`) to `contracts` (now 4 contracts).
     - Add `DefaultSchedulerQueueName` (`EnableNativePoisonMessageHandling: true`) to `queues` and `schedulerServiceUri` (`[schedulerContractUri]`) to `services`.
3. **`TopologyScriptGenerator.cs` (edit):**
   - Update header comment to use `TopologyModel.CurrentSchemaVersion` and insert `TopologyModel.CurrentSchemaDescription`.
   - Add `BuildScheduledMessagesTableSql(model.SchemaName)` to `GenerateProvisioningStatements(model)`:
     - Idempotent `CREATE TABLE [{schema}].[ScheduledMessages]` with columns from spec §4 (`TokenId` PK, `ConversationHandle` UQ, `OperationKind`, `TargetEndpoint`, `PartitionKey`, `MessageTypesJson`, `EnvelopeJsonUtf8`, `ScheduledEnqueueTimeUtc` `DATETIME2(3)`, `Status` `TINYINT DEFAULT (0)`, `CreatedAtUtc` `DATETIME2(3)`, `DispatchedAtUtc` `DATETIME2(3)`).
     - Idempotent `CREATE NONCLUSTERED INDEX [IX_{schema}_ScheduledMessages_Status_ScheduledEnqueueTimeUtc] ON [{schema}].[ScheduledMessages] ([Status], [ScheduledEnqueueTimeUtc] ASC) INCLUDE ([TokenId], [OperationKind], [TargetEndpoint], [PartitionKey], [CreatedAtUtc], [DispatchedAtUtc])`.
   - In `GenerateLeastPrivilegeGrantScript`:
     - Add `GRANT SELECT, INSERT, UPDATE, DELETE ON [{schema}].[ScheduledMessages] TO [{role}];`.
     - (Queue `RECEIVE`, service `SEND`, and `VIEW DEFINITION` for `q_scheduler` / `scheduler` service / `scheduler` contract emit automatically from `model.Queues`, `model.Services`, `model.Contracts`.)
4. **`TopologyProvisioner.cs` (edit):**
   - In `PurgeBrokerStateTablesAsync`: add `DELETE FROM [{schema}].[ScheduledMessages];` alongside `DialogPool` and `DelayedRetryState`.
   - In `UpsertSchemaVersionAsync`:
     - Before inserting `Version = CurrentSchemaVersion`, check `SELECT TOP (1) [ServiceBrokerGuid] FROM {versionsTable} ORDER BY [Version] DESC;` so upgrading v1 -> v2 also detects `NEW_BROKER` if the broker GUID changed.
     - Insert row with `TopologyModel.CurrentSchemaDescription` and `TopologyModel.LibraryVersion`.
   - In `ValidateAppliedSchemaVersionAsync`:
     - If `appliedVersion is > TopologyModel.CurrentSchemaVersion` -> throw `IncompatibleSchemaVersionException`.
     - If `appliedVersion is null or < TopologyModel.CurrentSchemaVersion` -> add `$"SCHEMA VERSION:{TopologyModel.CurrentSchemaVersion}"` to `missing`.

---

## Part C — Configuration & Event IDs (`Configuration/`, `Infrastructure/`)

1. **`SqlServerTransportOptions.cs` (edit):**
   - Add `public bool DeleteCompletedScheduledMessages { get; set; } = true;` with XML docs explaining default delete-on-dispatch/cancel vs opt-in audit retention (`false`).
2. **`ServiceBrokerServiceDefaults.cs` (edit):**
   - Add `DefaultScheduledPeekCount = 50`, `MaxScheduledPeekCount = 500`.
3. **`ManagementOptions.cs` & `ManagementOptionsValidator.cs` (edit):**
   - Add `DefaultScheduledPeekCount` (default `50`) and `MaxScheduledPeekCount` (default `500`), validated `>= 1` and `DefaultScheduledPeekCount <= MaxScheduledPeekCount`.
4. **`ServiceBrokerLogEventIds.cs` (edit):**
   - Add `MessageScheduled = 2005`, `ScheduledMessageCancelled = 2006`, `ScheduledMessageWorkerTransientOutage = 4011`, `ScheduledMessageWorkerConnectivityRecovered = 4012`.

---

## Part D — Persistence Layer (`ServiceBroker.Net.Service/Persistence/`)

1. **`ScheduledMessageEntry.cs` (new public record):**
   - `TokenId`, `OperationKind` (`ScheduledMessageOperationKind`), `TargetEndpoint`, `PartitionKey`, `MessageTypes` (`IReadOnlyList<string>`), `EnvelopeJsonUtf8` (`ReadOnlyMemory<byte>`), `ScheduledEnqueueTimeUtc` (`DateTimeOffset`).
2. **`ScheduledMessageRecord.cs` (new public record for Management API inspection):**
   - `TokenId`, `ConversationHandle`, `OperationKind`, `TargetEndpoint`, `PartitionKey`, `MessageTypes`, `EnvelopeJsonUtf8`, `ScheduledEnqueueTimeUtc`, `Status`, `CreatedAtUtc`, `DispatchedAtUtc`.
3. **`IScheduledMessageStore.cs` (new public interface):**
   - `InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, Guid conversationHandle, ScheduledMessageOperationKind operationKind, string? targetEndpoint, string? partitionKey, IReadOnlyList<string>? messageTypes, ReadOnlyMemory<byte> envelopeJsonUtf8, DateTime scheduledEnqueueTimeUtc, DateTime createdAtUtc, CancellationToken cancellationToken = default)`
   - `ClaimForDispatchAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, bool deleteOnCompletion, DateTime dispatchedAtUtc, CancellationToken cancellationToken = default)` -> `Task<ScheduledMessageEntry?>`
   - `CancelAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, bool deleteOnCompletion, CancellationToken cancellationToken = default)` -> `Task<Guid?>` (returns `ConversationHandle` if a `Pending` row was atomically cancelled; `null` otherwise)
   - `ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default)` -> `Task<IReadOnlyList<ScheduledMessageRecord>>`
   - `CountPendingAsync(string schemaName, CancellationToken cancellationToken = default)` -> `Task<long>`
4. **`SqlScheduledMessageStore.cs` (new internal sealed class):**
   - Parameterized SQL for all queries; schema-qualified table via `SqlIdentifierValidator.FormatSchemaQualifiedObject`.
   - **PK-first lock order in `ClaimForDispatchAsync`:**
     ```sql
     DECLARE @tokenId UNIQUEIDENTIFIER;
     SELECT @tokenId = [TokenId]
     FROM [sb].[ScheduledMessages]
     WHERE [ConversationHandle] = @handle AND [Status] = 0;

     IF @tokenId IS NOT NULL
     BEGIN
         -- When deleteOnCompletion == true:
         DELETE FROM [sb].[ScheduledMessages]
         OUTPUT DELETED.[TokenId], DELETED.[OperationKind], DELETED.[TargetEndpoint],
                DELETED.[PartitionKey], DELETED.[MessageTypesJson], DELETED.[EnvelopeJsonUtf8],
                DELETED.[ScheduledEnqueueTimeUtc]
         WHERE [TokenId] = @tokenId AND [Status] = 0;
         -- When deleteOnCompletion == false:
         UPDATE [sb].[ScheduledMessages]
         SET [Status] = 1, [DispatchedAtUtc] = @dispatchedAtUtc
         OUTPUT INSERTED.[TokenId], INSERTED.[OperationKind], INSERTED.[TargetEndpoint],
                INSERTED.[PartitionKey], INSERTED.[MessageTypesJson], INSERTED.[EnvelopeJsonUtf8],
                INSERTED.[ScheduledEnqueueTimeUtc]
         WHERE [TokenId] = @tokenId AND [Status] = 0;
     END
     ```
   - **PK-first lock order in `CancelAsync`:**
     - `deleteOnCompletion == true`: `DELETE FROM [sb].[ScheduledMessages] OUTPUT DELETED.[ConversationHandle] WHERE [TokenId] = @tokenId AND [Status] = 0;`
     - `deleteOnCompletion == false`: `UPDATE [sb].[ScheduledMessages] SET [Status] = 2 OUTPUT INSERTED.[ConversationHandle] WHERE [TokenId] = @tokenId AND [Status] = 0;`
   - `ListPendingAsync`: `SELECT TOP (@maxCount) ... FROM [sb].[ScheduledMessages] WHERE [Status] = 0 ORDER BY [ScheduledEnqueueTimeUtc] ASC, [TokenId] ASC;`
   - `CountPendingAsync`: `SELECT COUNT_BIG(*) FROM [sb].[ScheduledMessages] WHERE [Status] = 0;`

---

## Part E — Broker Scheduling Service, Worker & Atomic Settlement (`ServiceBroker.Net.Service/Broker/`)

1. **`ScheduleMessageCommand.cs` (new public sealed record):**
   - `Guid TokenId`, `ScheduledMessageOperationKind OperationKind`, `string? EndpointName`, `string? PartitionKey`, `IReadOnlyList<string> MessageTypes`, `ReadOnlyMemory<byte> EnvelopeJsonUtf8`, `DateTimeOffset ScheduledEnqueueTimeUtc`.
2. **`ScheduledMessageResult.cs` (new public sealed record):**
   - `Guid TokenId`, `Guid MessageId`, `DateTimeOffset ScheduledEnqueueTimeUtc`, `bool DispatchedImmediately`.
3. **`IScheduledMessageService.cs` (new public interface):**
   - `Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default)`
   - `Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default)`
   - `Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default)`
4. **`ScheduledMessageService.cs` (new public sealed partial class : `IScheduledMessageService`):**
   - Validates `command` (non-empty `EnvelopeJsonUtf8`, size `<= _options.MaxMessageSizeBytes` -> `MessageTooLargeException`, valid `EndpointName` via `SqlIdentifierValidator.ValidateEndpointName` for `Send`, non-empty `MessageTypes` fallback from envelope for `Publish`, `TokenId = command.TokenId == Guid.Empty ? Guid.CreateVersion7() : command.TokenId`).
   - Normalizes `scheduledUtc = command.ScheduledEnqueueTimeUtc.ToUniversalTime()`.
   - Computes `double totalSeconds = Math.Ceiling((scheduledUtc - nowUtc).TotalSeconds)`:
     - If `totalSeconds > int.MaxValue` -> throw `ServiceBrokerConfigurationException`.
     - If `totalSeconds <= 0`: dispatches immediately on `transaction` via `_dispatcher.SendOnTransactionAsync` or `_dispatcher.PublishOnTransactionAsync` (returns `DispatchedImmediately: true`).
     - If `totalSeconds >= 1`: opens self-dialog (`model.SchedulerServiceUri` -> `model.SchedulerServiceUri`, `model.SchedulerContractUri`, `brokerInstanceSpecifier: "CURRENT DATABASE"`), calls `_store.InsertAsync(...)`, calls `_transport.BeginConversationTimerAsync(transaction, timerHandle, (int)totalSeconds, cancellationToken)`, records `ServiceBrokerMetrics.RecordMessageScheduled(...)` and structured log (`EventId 2005`).
   - `CancelAsync(Guid tokenId, CancellationToken ct)`:
     - Returns `false` for `Guid.Empty`.
     - Opens SQL transaction, calls `_store.CancelAsync(tx, model.SchemaName, tokenId, _options.DeleteCompletedScheduledMessages, ct)`.
     - If `handle is { } conversationHandle`: calls `_transport.TryEndConversationIgnoringDialogErrorsAsync(tx, conversationHandle, ct)` (NO `WITH CLEANUP`!), commits, records `ServiceBrokerMetrics.RecordScheduledMessageCancelled(ServiceBrokerDiagnostics.Components.Service)` and structured log (`EventId 2006`), returns `true`.
     - Otherwise commits and returns `false`.
5. **`ScheduledMessageWorker.cs` (new public sealed partial class : `BackgroundService`):**
   - Reuses `SqlQueueReceiveLoop.TryInitializeTopologyAsync` and `SqlQueueReceiveLoop.RunAsync` listening on `model.SchedulerQueueName` (`[sb].[q_scheduler]`) — strictly event-driven `WAITFOR (RECEIVE)`, zero table polling.
   - On `ServiceBrokerSystemMessageTypes.DialogTimer`:
     - Calls `_store.ClaimForDispatchAsync(tx, schemaName, message.ConversationHandle, _options.DeleteCompletedScheduledMessages, _timeProvider.GetUtcNow().UtcDateTime, ct)`.
     - If claimed (`entry is not null`):
       - `Send`: resolves target service URI via `_topologyStateProvider.ResolveTargetServiceUri(entry.TargetEndpoint!)` and calls `_dispatcher.SendOnTransactionAsync(...)`.
       - `Publish`: calls `_dispatcher.PublishOnTransactionAsync(...)`.
       - Enqueues post-commit callback incrementing `_dispatchedCount` and recording `ServiceBrokerMetrics.RecordScheduledMessageDispatched(...)`.
     - Always calls `_transport.TryEndConversationIgnoringDialogErrorsAsync(tx, message.ConversationHandle, ct)`.
   - On non-`DialogTimer` system messages (`EndDialog`, `Error`): delegates to `_systemHandler.TryHandleAsync(...)`.
   - Exposes `public long DispatchedCount => Volatile.Read(ref _dispatchedCount);`.
6. **`DownstreamScheduleItem.cs` (new internal sealed record) & `DeliveryAckPayload.cs` (edit):**
   - Add `IReadOnlyList<DownstreamScheduleItem>? DownstreamSchedules = null` to `DeliveryAckPayload`.
7. **`MessageSettlementProcessor.cs` (edit):**
   - Require **non-null** `IScheduledMessageService scheduledMessageService` in constructor (guarded with `ArgumentNullException.ThrowIfNull(scheduledMessageService)` — zero optional-null DI workaround).
   - Update `EndpointReceiveCoordinator` (if constructed manually) and the 6 existing unit-test call sites:
     - `src/ServiceBroker.Net.Tests/Unit/EndpointReceiveCoordinatorSplitUnitTests.cs` (2 sites)
     - `src/ServiceBroker.Net.Tests/Unit/Review3ServiceFixesUnitTests.cs` (1 site)
     - `src/ServiceBroker.Net.Tests/Unit/ServiceBoundariesAndSqlDecouplingUnitTests.cs` (1 site)
     - `src/ServiceBroker.Net.Tests/Unit/ServiceBrokerAbstractionsUnitTests.cs` (1 site)
     - `src/ServiceBroker.Net.Tests/Unit/ServiceComplexityAndManagementApiUnitTests.cs` (1 site)
   - In `ProcessAckAsync`: iterate `ack.DownstreamSchedules` (when non-empty) and call `_scheduledMessageService.ScheduleOnTransactionAsync(transaction, ..., cancellationToken)` inside the exact SQL `RECEIVE` transaction.

---

## Part F — gRPC Layer (`ServiceBroker.Net.Service/Grpc/`)

1. **`BrokerGrpcService.cs` (edit):**
   - Inject required non-null `IScheduledMessageService`.
   - Implement `ScheduleMessage(ScheduleMessageRequest, ServerCallContext)`: validate `request.ScheduledMessage` and `Message`, parse optional `token_id`, extract W3C trace context, start `StartServiceIngestActivity(Operations.Schedule, ...)`, tag `ServiceBrokerScheduleTokenId`, call `_scheduledMessageService.ScheduleAsync(...)`, return `ScheduleMessageResponse`.
   - Implement `CancelScheduledMessage(CancelScheduledMessageRequest, ServerCallContext)`: parse `token_id` (throw `InvalidArgument` on malformed/empty GUID), call `_scheduledMessageService.CancelAsync(...)`, return `CancelScheduledMessageResponse { Cancelled = cancelled }`.
2. **`GrpcConsumeStreamSession.cs` (edit):**
   - In `MapAck(DeliveryAck ack)`: map `ack.DownstreamSchedules` to `DownstreamScheduleItem[]` (validating `token_id` / `operation_kind`).

---

## Part G — Management API, Diagnostics, WebUI & DI Wiring

1. **`Management/ManagementHeaderSanitizer.cs` (new internal static helper):**
   - Extract `SanitizeHeadersForDto` / `IsSensitiveHeaderKey` from `DeadLetterManagementService` so both DLQ and Scheduled Message inspection share identical `NFR-011` redaction logic.
2. **`Management/ScheduledMessageManagementService.cs` (new public sealed class):**
   - `ListScheduledMessagesAsync(int? maxCount = null, CancellationToken ct = default)` -> `ScheduledMessagesResponse` (clamps `maxCount` to `[1, _options.MaxScheduledPeekCount]`, default `_options.DefaultScheduledPeekCount`; deserializes `EnvelopeJsonUtf8` safely to populate `MessageId`, `PrimaryMessageType`, sanitized `Headers`, and `Payload` only when `_options.EnablePayloadInspection == true`; sets `PayloadRedacted = !_options.EnablePayloadInspection`).
   - `CancelScheduledMessageAsync(string tokenId, CancellationToken ct = default)` -> `CancelScheduledMessageResponse` (enforces `ManagementGuard.EnsureWriteAllowed(_options, "Cancel scheduled message")`, validates `Guid.TryParse` && `!= Guid.Empty` throwing `ManagementOperationValidationException` -> `400 Bad Request`, calls `_scheduledMessageService.CancelAsync(...)`).
3. **`Management/ManagementApiEndpoints.cs` (edit):**
   - Map `GET /api/v1/scheduled` (`ListScheduledMessages`) -> `200 OK` (`ScheduledMessagesResponse`), `400`, `404`, `503`.
   - Map `DELETE /api/v1/scheduled/{tokenId}` (`CancelScheduledMessage`) -> `200 OK` (`CancelScheduledMessageResponse`) if cancelled, `404 Not Found` (`ProblemDetails` with `extensions["tokenId"]` & `extensions["cancelled"] = false`) if not found/already dispatched, `400`, `403`, `503`.
4. **`Management/PipelineDiagnosticsService.cs` (edit):**
   - Require **non-null** `IScheduledMessageStore scheduledMessageStore` in constructor (guarded with `ArgumentNullException.ThrowIfNull(scheduledMessageStore)` — zero optional-null DI workaround).
   - Update the 3 existing unit-test call sites in `src/ServiceBroker.Net.Tests/Unit/ServiceComplexityAndManagementApiUnitTests.cs`.
   - Exclude `model.SchedulerQueueName` in `IsDiscoveredUserEndpointQueue(...)`.
   - Pass positional `SchedulerQueueDepth = GetQueueRowCount(snapshot.QueueStats, model.SchedulerQueueName)` and `PendingScheduledMessageCount = await TryCountPendingScheduledAsync(model.SchemaName, ct)` (catching `InvalidObjectName` / `PermissionDenied` -> `0`) to `new PipelineOverviewDto(...)`.
5. **`WebUi/monitoring.html` (edit):**
   - Add **Scheduled** KPI card (`PendingScheduledMessageCount`).
   - Add **Scheduled Messages** tab (`tab-scheduled`) loading `GET /api/v1/scheduled` with Token ID, Kind, Target/Type, Scheduled (UTC), Status, Payload (redacted badge when `payloadRedacted`), and `Cancel` button calling `DELETE /api/v1/scheduled/{tokenId}` (disabled when `readOnlyMode`).
6. **`ServiceBrokerServiceExtensions.cs` (edit):**
   - Register `IScheduledMessageStore` (`SqlScheduledMessageStore`), `IScheduledMessageService` (`ScheduledMessageService`), `ScheduledMessageWorker` (singleton + `AddHostedService(sp => sp.GetRequiredService<ScheduledMessageWorker>())`), and `ScheduledMessageManagementService`.

---

## Part H — Wave 2 Unit Tests

- Update `TopologyModelAndScriptGeneratorTests` for Schema v2 (`SchedulerContractUri`, `SchedulerQueueName`, `SchedulerServiceUri`, counts, `[sb].[ScheduledMessages]` DDL/index/grants, zero `ACTIVATION`, zero `WITH CLEANUP`).
- Add `src/ServiceBroker.Net.Tests/Unit/ScheduledMessageServiceTests.cs` (fake `IScheduledMessageStore`/`IServiceBrokerTransport`/`IBrokerMessageDispatcher`):
  - Delay clamping (`Math.Ceiling`), `<= 0` immediate dispatch, `> int.MaxValue` rejection, `CancelAsync` happy path & already-dispatched path, `ScheduledMessageWorker` `DialogTimer` dispatch vs already-cancelled no-op, `MessageSettlementProcessor` `downstream_schedules` execution, `ScheduledMessageManagementService` redaction & `ReadOnlyMode`, `PipelineDiagnosticsService` excluding `q_scheduler` and reporting positional `SchedulerQueueDepth` & `PendingScheduledMessageCount`.

---

## Wave 2 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --filter TestCategory=Unit`.
