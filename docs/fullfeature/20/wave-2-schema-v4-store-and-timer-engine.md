# Wave 2 — Schema v4 DDL, Store & Atomic Fire-and-Rearm Timer Engine (`ServiceBroker.Net.Service`)

## Goal
Implement Schema v4 (`[sb].[RecurringSchedules]` + filtered unique index + listing index + `ValidateOnly` checks + `TopologyScriptGenerator` DDL & `sb_service_runtime` least-privilege grants), `SqlRecurringScheduleStore`, `RecurringScheduleService`, startup orphan timer reconciliation, and atomic fire-and-rearm inside `ScheduledMessageWorker` — strictly zero table polling, zero AB-BA deadlocks, and zero `WITH CLEANUP`.

## Files to Create / Modify

### Part A — Schema v4 Topology & Zero-DDL Production Parity (`src/ServiceBroker.Net.Service/Topology/`)
1. **Modify `src/ServiceBroker.Net.Service/Topology/TopologyModel.cs`:**
   - Bump `CurrentSchemaVersion = 4;` (from `3`).
   - Update `LibraryVersion = "2.3.0";`.
   - Update `CurrentSchemaDescription = "ServiceBroker.NET v2.3 topology with recurring CRON schedules";`.
   - Add `public const string RecurringSchedulesTableName = "RecurringSchedules";`.
   - Add index-name formatting helpers:
     - `public static string FormatRecurringConversationHandleIndexName(string schemaName) => $"UX_{schemaName}_{RecurringSchedulesTableName}_ConversationHandle";`
     - `public static string FormatRecurringListingIndexName(string schemaName) => $"IX_{schemaName}_{RecurringSchedulesTableName}_IsPaused_NextFireTimeUtc";`
   - Add `RecurringSchedulesTableName` to `FixedMetadataTables` (7 metadata tables total).

2. **Modify `src/ServiceBroker.Net.Service/Topology/TopologyScriptGenerator.cs`:**
   - In `GenerateProvisioningStatements(ITopologyModel model)`: append `BuildRecurringSchedulesTableSql(model.SchemaName)` right after `BuildTemporaryEndpointsTableSql(model.SchemaName)`:
     ```sql
     IF NOT EXISTS (SELECT 1 FROM sys.tables AS t INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schema}' AND t.name = N'RecurringSchedules')
     CREATE TABLE [{schema}].[RecurringSchedules] (
         [ScheduleKey]        NVARCHAR(128)    NOT NULL,
         [ConversationHandle] UNIQUEIDENTIFIER NULL,
         [Origin]             TINYINT          NOT NULL DEFAULT (0),
         [CronExpression]     NVARCHAR(128)    NOT NULL,
         [TimeZoneId]         NVARCHAR(128)    NOT NULL,
         [MisfirePolicy]      TINYINT          NOT NULL DEFAULT (0),
         [OperationKind]      TINYINT          NOT NULL,
         [TargetEndpoint]     NVARCHAR(128)    NULL,
         [PartitionKey]       NVARCHAR(256)    NULL,
         [MessageTypesJson]   NVARCHAR(MAX)    NULL,
         [EnvelopeJsonUtf8]   VARBINARY(MAX)   NOT NULL,
         [TimeToLiveMs]       BIGINT           NULL,
         [IsPaused]           BIT              NOT NULL DEFAULT (0),
         [NextFireTimeUtc]    DATETIME2(3)     NULL,
         [LastFireTimeUtc]    DATETIME2(3)     NULL,
         [TotalFireCount]     BIGINT           NOT NULL DEFAULT (0),
         [CreatedAtUtc]       DATETIME2(3)     NOT NULL,
         [UpdatedAtUtc]       DATETIME2(3)     NOT NULL,
         [RowVersion]         ROWVERSION       NOT NULL,
         CONSTRAINT [PK_{schema}_RecurringSchedules] PRIMARY KEY CLUSTERED ([ScheduleKey])
     );
     IF NOT EXISTS (SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schema}' AND t.name = N'RecurringSchedules' AND i.name = N'UX_{schema}_RecurringSchedules_ConversationHandle')
         CREATE UNIQUE NONCLUSTERED INDEX [UX_{schema}_RecurringSchedules_ConversationHandle]
         ON [{schema}].[RecurringSchedules] ([ConversationHandle])
         WHERE [ConversationHandle] IS NOT NULL;
     IF NOT EXISTS (SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = N'{schema}' AND t.name = N'RecurringSchedules' AND i.name = N'IX_{schema}_RecurringSchedules_IsPaused_NextFireTimeUtc')
         CREATE NONCLUSTERED INDEX [IX_{schema}_RecurringSchedules_IsPaused_NextFireTimeUtc]
         ON [{schema}].[RecurringSchedules] ([IsPaused], [NextFireTimeUtc] ASC)
         INCLUDE ([ScheduleKey], [Origin], [CronExpression], [TimeZoneId], [MisfirePolicy], [OperationKind], [TargetEndpoint], [PartitionKey], [TimeToLiveMs], [LastFireTimeUtc], [TotalFireCount], [CreatedAtUtc], [UpdatedAtUtc]);
     ```
   - In `GenerateLeastPrivilegeGrantScript(...)`:
     - Add: `GRANT SELECT, INSERT, UPDATE, DELETE ON [{schema}].[RecurringSchedules] TO [{role}];` (zero DDL permissions).

3. **Modify `src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs`:**
   - Add `private const string IndexExistsSql = "SELECT 1 FROM sys.indexes AS i INNER JOIN sys.tables AS t ON i.object_id = t.object_id INNER JOIN sys.schemas AS s ON t.schema_id = s.schema_id WHERE s.name = @Schema AND t.name = @Table AND i.name = @Name;";`.
   - In `ValidateMetadataTablesAsync` (used by `ValidateOnly`): when `[sb].[RecurringSchedules]` exists, verify BOTH `UX_{schema}_RecurringSchedules_ConversationHandle` and `IX_{schema}_RecurringSchedules_IsPaused_NextFireTimeUtc` via `IndexExistsSql` without executing DDL; add `INDEX:[{schema}].[RecurringSchedules].[{indexName}]` to `missing` if absent.
   - In `PurgeBrokerStateTablesAsync` (on `NEW_BROKER` detection): add `UPDATE {recurringSchedulesTable} SET [ConversationHandle] = NULL;` so stale dialog handles are cleared while **preserving** all recurring schedule definitions for automatic startup re-arming.

### Part B — Service Configuration & Log Event IDs (`src/ServiceBroker.Net.Service/`)
1. **Modify `src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs`:**
   - Add `DefaultRecurringMisfireGracePeriod = TimeSpan.FromSeconds(60)`, `MinRecurringMisfireGracePeriod = TimeSpan.FromSeconds(1)`, `MaxRecurringMisfireGracePeriod = TimeSpan.FromHours(24)`.
2. **Modify `src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs`:**
   - Add `public TimeSpan RecurringMisfireGracePeriod { get; set; } = ServiceBrokerServiceDefaults.DefaultRecurringMisfireGracePeriod;`.
   - Validate in `SqlServerTransportOptionsValidator` (`MinRecurringMisfireGracePeriod .. MaxRecurringMisfireGracePeriod`).
3. **Modify `src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`:**
   - Add non-colliding IDs:
     - `RecurringScheduleUpserted = 2008`
     - `RecurringScheduleFired = 2009`
     - `RecurringScheduleMisfireSkipped = 2010`
     - `RecurringSchedulePaused = 2011`
     - `RecurringScheduleResumed = 2012`
     - `RecurringScheduleTriggered = 2013`
     - `RecurringScheduleDeleted = 2014`
     - `RecurringScheduleDialogCloseFailed = 2015`
     - `RecurringScheduleOrphanTimersReconciled = 2016`

### Part C — Persistence Layer (`src/ServiceBroker.Net.Service/Persistence/`)
One top-level type per file (`RCS1060`), strict DAG compliance (`Infrastructure`, `Configuration`, `Topology`, `Transport` only):
1. **Create `RecurringScheduleRecord.cs`** — Full persisted row DTO (including `RecurringScheduleOrigin Origin`) for management listing and inspection.
2. **Create `RecurringScheduleLockedRow.cs`** — Locked row snapshot returned inside an active SQL transaction (`ScheduleKey`, `ConversationHandle`, `Origin`, `CronExpression`, `TimeZoneId`, `MisfirePolicy`, `OperationKind`, `TargetEndpoint`, `PartitionKey`, `MessageTypes`, `EnvelopeJsonUtf8`, `TimeToLiveMs`, `IsPaused`, `NextFireTimeUtc`, `LastFireTimeUtc`, `TotalFireCount`).
3. **Create `RecurringScheduleCounts.cs`** — `public sealed record RecurringScheduleCounts(long TotalCount, long ActiveCount, long PausedCount);`
4. **Create `IRecurringScheduleStore.cs`:**
   - `Task<RecurringScheduleLockedRow?> GetForUpsertLockedAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default);` *(uses `WITH (UPDLOCK, HOLDLOCK)` on PK `[ScheduleKey]` so concurrent multi-replica inserts/updates serialize cleanly!)*
   - `Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default);`
   - `Task UpdateDefinitionAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default);`
   - `Task<RecurringScheduleLockedRow?> TryLockByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default);` *(strict PK-first lock order: `SELECT @key = [ScheduleKey] FROM ... WHERE [ConversationHandle] = @handle;` then `SELECT ... FROM ... WITH (UPDLOCK, ROWLOCK) WHERE [ScheduleKey] = @key AND [ConversationHandle] = @handle;`)*
   - `Task<RecurringScheduleLockedRow?> TryLockByKeyAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default);` *(`WITH (UPDLOCK, ROWLOCK)`)*
   - `Task RecordFireAndRearmAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime? lastFireTimeUtc, bool incrementFireCount, DateTime updatedAtUtc, CancellationToken cancellationToken = default);`
   - `Task SetPausedStateAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, bool isPaused, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime updatedAtUtc, CancellationToken cancellationToken = default);`
   - `Task<(bool Deleted, Guid? OldConversationHandle)> DeleteAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default);`
   - `Task<IReadOnlyList<string>> ListActiveKeysWithNullHandleAsync(string schemaName, CancellationToken cancellationToken = default);`
   - `Task<IReadOnlyList<RecurringScheduleRecord>> ListAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default);` *(ordered by `[IsPaused] ASC, [NextFireTimeUtc] ASC, [ScheduleKey] ASC`)*
   - `Task<RecurringScheduleCounts> GetCountsAsync(string schemaName, CancellationToken cancellationToken = default);`
5. **Create `RecurringScheduleWriteModel.cs`** — Write DTO (including `RecurringScheduleOrigin Origin`) for `InsertAsync` / `UpdateDefinitionAsync`.
6. **Create `SqlRecurringScheduleStore.cs`** — Parameterized `Microsoft.Data.SqlClient` implementation using `SqlIdentifierValidator.FormatSchemaQualifiedObject` and `DATETIME2(3)` UTC conversions; reads and persists `[Origin]` in all insert, lock, and listing queries (`UpdateDefinitionAsync` updates definition columns without changing `[Origin]`).

### Part D — Broker Engine & Atomic Fire-and-Rearm (`src/ServiceBroker.Net.Service/Broker/`)
Zero ASP.NET Core or gRPC imports (`ArchitectureGuardTests` enforced!):
1. **Create `UpsertRecurringScheduleCommand.cs`** — Command DTO (`ScheduleKey`, `CronExpression`, `TimeZoneId`, `MisfirePolicy`, `OperationKind`, `EndpointName`, `PartitionKey`, `MessageTypes`, `EnvelopeJsonUtf8`, `TimeToLiveMs`, `RecurringScheduleOrigin Origin = RecurringScheduleOrigin.Grpc`).
2. **Create `UpdateManualRecurringScheduleCommand.cs`** — Command DTO for updating an existing `Manual` schedule (`ScheduleKey`, `CronExpression`, `TimeZoneId`, `MisfirePolicy`, `OperationKind`, `EndpointName`, `PartitionKey`, `MessageTypes`, `TimeToLiveMs`, `HasPayloadUpdate`, `Payload`, `HasHeadersUpdate`, `Headers`).
3. **Create `RecurringScheduleAlreadyExistsException.cs`** — Pure broker exception (inheriting `ServiceBrokerException`, zero ASP.NET Core dependency) thrown when `CreateManualAsync` targets an already-existing `ScheduleKey` (either origin).
4. **Create `RecurringScheduleOriginConflictException.cs`** — Pure broker exception (inheriting `ServiceBrokerException`, zero ASP.NET Core dependency) thrown when gRPC `UpsertAsync` targets an existing `Manual` schedule or `UpdateManualAsync` targets an existing `Grpc` schedule.
5. **Create `RecurringScheduleUpsertOutcome.cs`** — `public sealed record RecurringScheduleUpsertOutcome(string ScheduleKey, DateTimeOffset? NextFireTimeUtc, bool IsPaused);`
6. **Create `RecurringScheduleActionOutcome.cs`** — `public sealed record RecurringScheduleActionOutcome(string ScheduleKey, bool Found, bool IsPaused, DateTimeOffset? NextFireTimeUtc, bool Changed);`
7. **Create `RecurringScheduleTriggerOutcome.cs`** — `public sealed record RecurringScheduleTriggerOutcome(string ScheduleKey, bool Found, Guid? MessageId, DateTimeOffset? TriggeredAtUtc);`
8. **Create `RecurringEnvelopeBuilder.cs`** — Pure helper taking template `MessageEnvelope` + `ScheduleKey` + `OperationKind` + `PartitionKey` + `TimeToLiveMs` + `fireTimeUtc` + `IMessageSerializer`:
   - Generates fresh UUIDv7 `MessageId = Guid.CreateVersion7()`.
   - Sets `CorrelationId = newMessageId`, `CausationId = null`, `ConversationId = null`, `SentAt = fireTimeUtc`, `ExpiresAt = timeToLiveMs is > 0 ? fireTimeUtc.AddMilliseconds(timeToLiveMs.Value) : null`.
   - Copies template headers (stripping stale `traceparent`/`tracestate` and injecting current active `Activity` if sampled), sets `ServiceBrokerHeaders.RecurringScheduleKey`, `ServiceBrokerHeaders.RecurringFireTimeUtc`, `ServiceBrokerHeaders.MessageKind`, and `ServiceBrokerHeaders.PartitionKey` (when non-empty).
   - Serializes via `IMessageSerializer.SerializeEnvelope(...)`.
9. **Create `IRecurringScheduleService.cs`:**
   - `Task<RecurringScheduleUpsertOutcome> UpsertAsync(UpsertRecurringScheduleCommand command, CancellationToken cancellationToken = default);`
   - `Task<RecurringScheduleRecord> CreateManualAsync(UpsertRecurringScheduleCommand command, CancellationToken cancellationToken = default);`
   - `Task<RecurringScheduleRecord?> UpdateManualAsync(UpdateManualRecurringScheduleCommand command, CancellationToken cancellationToken = default);` *(returns `null` when `ScheduleKey` does not exist; throws `RecurringScheduleOriginConflictException` when existing row is `Grpc`)*
   - `Task<RecurringScheduleActionOutcome> PauseAsync(string scheduleKey, CancellationToken cancellationToken = default);`
   - `Task<RecurringScheduleActionOutcome> ResumeAsync(string scheduleKey, CancellationToken cancellationToken = default);`
   - `Task<RecurringScheduleTriggerOutcome> TriggerNowAsync(string scheduleKey, CancellationToken cancellationToken = default);`
   - `Task<bool> DeleteAsync(string scheduleKey, CancellationToken cancellationToken = default);`
   - `Task<bool> ProcessDialogTimerAsync(IBrokerTransactionContext transaction, string schemaName, Guid timerHandle, List<Action> postCommitActions, CancellationToken cancellationToken = default);` *(returns `true` if the handle belonged to a recurring schedule and was re-armed on the same open dialog, meaning `ScheduledMessageWorker` MUST NOT end the dialog; returns `false` when the dialog should be ended cleanly!)*
   - `Task<int> ReconcileOrphanedTimersAsync(CancellationToken cancellationToken = default);`
10. **Create `RecurringScheduleService.cs`:**
   - `UpsertAsync`:
     - Validates `ScheduleKey` (`RecurringScheduleKeyValidator.Validate`), `CronExpression.Parse`, `CronExpression.ResolveTimeZone`, `MisfirePolicy` (`Enum.IsDefined`), `TimeToLiveMs >= 0`, envelope non-empty and `<= MaxMessageSizeBytes`, deserializable `MessageEnvelope`, valid `EndpointName` (Send) or non-empty `MessageTypes` (Publish).
     - Transaction 1: calls `GetForUpsertLockedAsync` (`UPDLOCK, HOLDLOCK`):
       - If existing row has `Origin == RecurringScheduleOrigin.Manual` (and `command.Origin == RecurringScheduleOrigin.Grpc`): throws `RecurringScheduleOriginConflictException` without modifying the row or opening any dialog.
       - If existing row has `IsPaused == true`: updates definition columns, preserves `IsPaused = true`, `ConversationHandle = null`, `NextFireTimeUtc = null`, returns `oldHandle = existing.ConversationHandle`.
       - Otherwise (new or active existing): computes `nextFireUtc = cron.GetNextOccurrence(nowUtc, tz)`. If `nextFireUtc is { } dueUtc`, opens fresh self-dialog `@newHandle` on `[sb].[q_scheduler]` (`CURRENT DATABASE`), arms timer clamped to `1..int.MaxValue` seconds (`ComputeClampedTimerSeconds(dueUtc, nowUtc)`), and inserts/updates the row with `ConversationHandle = @newHandle`, `NextFireTimeUtc = dueUtc`, `IsPaused = false`, `Origin = command.Origin`. Captures `oldHandle = existing?.ConversationHandle`.
     - Post-commit: if `oldHandle is { } prev`, closes `prev` in autonomous Transaction 2 (`TryEndConversationIgnoringDialogErrorsAsync`, 5s bounded timeout unlinked from caller token). Records metric `RecordRecurringScheduleUpserted(Service)` and logs `EventId 2008`.
   - `CreateManualAsync`:
     - Validates command identically to `UpsertAsync` with `Origin = RecurringScheduleOrigin.Manual`.
     - Transaction 1: calls `GetForUpsertLockedAsync` (`UPDLOCK, HOLDLOCK`). If a row already exists (either `Grpc` or `Manual`), throws `RecurringScheduleAlreadyExistsException`. Otherwise computes `nextFireUtc`, opens & arms a fresh self-dialog on `[sb].[q_scheduler]` (when `nextFireUtc != null`), inserts with `Origin = RecurringScheduleOrigin.Manual`, `IsPaused = false`, commits, records metric `RecordRecurringScheduleUpserted(Service)` + logs `EventId 2008`, and returns the persisted `RecurringScheduleRecord`.
   - `UpdateManualAsync`:
     - Validates `ScheduleKey`, `CronExpression`, `TimeZoneId`, `MisfirePolicy`, `TimeToLiveMs`, target/message types, and any provided `Payload`/`Headers`.
     - Transaction 1: calls `GetForUpsertLockedAsync` (`UPDLOCK, HOLDLOCK`). If `null`, returns `null`. If `existing.Origin != RecurringScheduleOrigin.Manual`, throws `RecurringScheduleOriginConflictException` without modifying the row.
     - Reconstructs template `MessageEnvelope` from `existing.EnvelopeJsonUtf8`: preserves stored `Payload` when `!command.HasPayloadUpdate`, preserves stored `Headers` when `!command.HasHeadersUpdate`, updates `MessageType`/`MessageTypes`/`DestinationService`/`Headers` (`sb-message-kind`, `sb-partition-key`) consistent with updated target/kind, re-serializes enforcing `MaxMessageSizeBytes`.
     - Preserves `existing.IsPaused`: if paused, keeps `ConversationHandle = null`, `NextFireTimeUtc = null`; if active, computes `nextFireUtc`, opens & arms fresh dialog `@newHandle`, updates definition columns, captures `oldHandle = existing.ConversationHandle`.
     - Post-commit: closes `oldHandle` in autonomous Transaction 2 (zero AB-BA deadlocks), logs `EventId 2008`, returns the updated `RecurringScheduleRecord`.
   - `PauseAsync`: *(applies to both `Grpc` and `Manual`)* Transaction 1 locks by key (`UPDLOCK, ROWLOCK`); if missing returns `Found = false`; if already paused returns `Found = true, IsPaused = true, Changed = false`; otherwise clears `ConversationHandle = NULL`, `NextFireTimeUtc = NULL`, sets `IsPaused = true`, commits, and closes `oldHandle` in autonomous Transaction 2.
   - `ResumeAsync`: *(applies to both `Grpc` and `Manual`)* Transaction 1 locks by key (`UPDLOCK, ROWLOCK`); if missing returns `Found = false`; if already active returns `Found = true, IsPaused = false, Changed = false`; otherwise computes `nextFireUtc`, opens & arms fresh dialog (if `nextFireUtc != null`), updates row to `IsPaused = false`, commits.
   - `TriggerNowAsync`: *(applies to both `Grpc` and `Manual`)* Transaction 1 locks by key (`UPDLOCK, ROWLOCK`); if missing returns `Found = false`; builds fresh envelope via `RecurringEnvelopeBuilder`, dispatches via `IBrokerMessageDispatcher` (`SendOnTransactionAsync` or `PublishOnTransactionAsync`), updates `LastFireTimeUtc = nowUtc`, `TotalFireCount += 1`, `UpdatedAtUtc = nowUtc` (preserving `IsPaused`, `ConversationHandle`, `NextFireTimeUtc`), commits, records `RecordRecurringScheduleFired(target, Manual)`.
   - `DeleteAsync`: *(applies to both `Grpc` and `Manual`)* Transaction 1 deletes row returning `oldHandle`; post-commit closes `oldHandle` in autonomous Transaction 2.
   - `ProcessDialogTimerAsync`:
     - Calls `TryLockByConversationHandleAsync`. If `null` or `IsPaused`: returns `false` (worker ends stale dialog cleanly).
     - Evaluates `nowUtc = _timeProvider.GetUtcNow().ToUniversalTime()`:
       - If `row.NextFireTimeUtc is { } expectedUtc && nowUtc < expectedUtc`: early wakeup (e.g., clamped `int.MaxValue` timer) -> re-arm same `timerHandle` for remaining seconds, return `true`.
       - Determine misfire: `bool isMisfire = row.NextFireTimeUtc is { } due && (nowUtc - due) > _options.RecurringMisfireGracePeriod;`.
       - Compute `DateTimeOffset referenceAfter = row.NextFireTimeUtc is { } dueRef && dueRef > nowUtc ? dueRef : nowUtc;` -> `DateTimeOffset? nextFireUtc = cron.GetNextOccurrence(referenceAfter, tz);`.
       - If `isMisfire && row.MisfirePolicy == RecurringMisfirePolicy.SkipMissed`:
         - Do NOT dispatch; update `NextFireTimeUtc = nextFireUtc`, `ConversationHandle = nextFireUtc.HasValue ? timerHandle : null`, `UpdatedAtUtc = nowUtc`.
         - If `nextFireUtc.HasValue`, re-arm `BEGIN CONVERSATION TIMER (timerHandle) TIMEOUT = @clampedSeconds`, add post-commit metric `RecordRecurringScheduleMisfireSkipped` + warning log `EventId 2010`, return `true`. Else return `false`.
       - Otherwise (on-time OR `FireOnceIfMissed` catch-up):
         - Build fresh envelope via `RecurringEnvelopeBuilder` with fresh UUIDv7 `MessageId`, dispatch via `IBrokerMessageDispatcher` on `transaction`, update `LastFireTimeUtc = nowUtc`, `TotalFireCount += 1`, `NextFireTimeUtc = nextFireUtc`, `ConversationHandle = nextFireUtc.HasValue ? timerHandle : null`, `UpdatedAtUtc = nowUtc`.
         - If `nextFireUtc.HasValue`, re-arm `BEGIN CONVERSATION TIMER (timerHandle) TIMEOUT = @clampedSeconds`, add post-commit metric `RecordRecurringScheduleFired(target, isMisfire ? MisfireCatchup : Timer)` + info log `EventId 2009`, return `true`. Else add post-commit metric/log and return `false` (no future occurrences -> end dialog cleanly).
   - `ReconcileOrphanedTimersAsync`: queries `ListActiveKeysWithNullHandleAsync` and for each key runs an autonomous transaction (`TryLockByKeyAsync`) verifying `IsPaused == false && ConversationHandle == null`, computing `nextFireUtc`, opening & arming a fresh dialog, and updating the row. Logs `EventId 2016` if count > 0.
11. **Modify `src/ServiceBroker.Net.Service/Broker/ScheduledMessageWorker.cs`:**
   - Inject optional `IRecurringScheduleService? recurringScheduleService = null` (backward-compatible with existing unit tests).
   - In `ExecuteAsync`: call `await _recurringScheduleService.ReconcileOrphanedTimersAsync(stoppingToken)` once right after `TryInitializeTopologyAsync` succeeds (catching transient errors safely into the loop if needed).
   - In `ProcessDialogTimerAsync`:
     - First try one-shot `_store.ClaimForDispatchAsync(...)` (existing path). If found -> dispatch and end dialog.
     - Else if `_recurringScheduleService is not null`: call `bool rearmed = await _recurringScheduleService.ProcessDialogTimerAsync(transaction, schemaName, timerHandle, postCommitActions, cancellationToken)`. If `rearmed`, return immediately WITHOUT calling `TryEndConversationIgnoringDialogErrorsAsync`!
     - Otherwise end `timerHandle` cleanly via `TryEndConversationIgnoringDialogErrorsAsync`.
   - Track `RecurringDispatchedCount` (optional diagnostic property) and note `endedHandles` in `ProcessBatchAsync` MUST only add `timerHandle` when the dialog was actually ended (not re-armed).
12. **Modify `src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs`:**
   - Register `ISingleton`: `IRecurringScheduleStore -> SqlRecurringScheduleStore` and `IRecurringScheduleService -> RecurringScheduleService`.
13. **Modify `src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs`:**
    - In `RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup`: assert `SqlRecurringScheduleStore.cs` and `RecurringScheduleService.cs` exist and are covered by the `WITH CLEANUP` scan!

### Part E — Unit & SQL Server Integration Tests
1. **Update existing Topology unit tests** asserting `CurrentSchemaVersion == 4` and `MetadataTables.Count == 7` (plus verify `RecurringSchedules` DDL, filtered unique index, listing index, and `sb_service_runtime` grant in `TopologyScriptGenerator`).
2. **Create `src/ServiceBroker.Net.Tests/Unit/RecurringScheduleServiceTests.cs` (`[TestCategory(TestCategories.Unit)]`):**
   - Pure mock/fake-store tests covering: fresh UUIDv7 `MessageId` + `ExpiresAt` + recurring headers on fire, `SkipMissed` vs `FireOnceIfMissed` beyond `RecurringMisfireGracePeriod`, on-time wakeup within grace period, early wakeup re-arm without firing, paused row skipping dispatch & ending stale dialog, upsert preserving `IsPaused = true`, `TriggerNow` on paused schedule, `int.MaxValue` timer clamping, and `Grpc` vs `Manual` origin isolation (`UpsertAsync` throws `RecurringScheduleOriginConflictException` on `Manual`, `CreateManualAsync` throws `RecurringScheduleAlreadyExistsException` on existing `Grpc`/`Manual`, `UpdateManualAsync` throws `RecurringScheduleOriginConflictException` on `Grpc`, preserves `IsPaused`, preserves stored payload/headers when `!HasPayloadUpdate`/`!HasHeadersUpdate`, and `Pause`/`Resume`/`TriggerNow`/`Delete` work on both origins).
3. **Create `src/ServiceBroker.Net.Tests/Integration/RecurringSchedulingIntegrationTests.cs` (`[TestCategory(TestCategories.Integration)]`):**
   - `SchemaV3ToV4UpgradeAndNewBrokerReconciliation`: manually seed Schema v3 DB -> `AutoCreate` upgrades cleanly to v4 with table + both indexes -> upsert active schedule -> `ALTER DATABASE SET NEW_BROKER` -> `AutoCreate` resets `ConversationHandle = NULL` preserving row -> `ReconcileOrphanedTimersAsync` re-arms fresh timer and delivers!
   - `ValidateOnlyDetectsMissingRecurringTableOrIndex`: verifies `ValidateOnly` catches missing `[sb].[RecurringSchedules]` AND missing `UX_*` / `IX_*` indexes without executing DDL.
   - `LeastPrivilegeZeroDdlRoleExecutesRecurringLifecycle`: provisions via `TopologyScriptGenerator.GenerateProvisioningScript(model, grantRoleName: "sb_service_runtime")`, connects as zero-DDL user in `ValidateOnly`, executes Upsert -> Fire (2+ ticks with distinct `MessageId`s) -> Pause -> TriggerNow -> Resume -> Delete.
   - `AtomicFireAndRearmDeliversDistinctMessageIdsAndHeaders`: 6-field CRON (`*/2 * * * * *`) fires >= 3 times with distinct `MessageId`s, fresh `SentAt`/`ExpiresAt`, `sb-recurring-schedule-key`, `sb-recurring-fire-time-utc`, and `TotalFireCount >= 3` — with **0** leaked dialogs in `sys.conversation_endpoints` after delete!
   - `MisfirePoliciesSkipMissedVsFireOnceIfMissed`: simulates overdue `NextFireTimeUtc` past `RecurringMisfireGracePeriod` and verifies `SkipMissed` skips dispatch while `FireOnceIfMissed` fires exactly once and advances `NextFireTimeUtc`.
   - `EightConcurrentReplicasUpsertSameScheduleKeyConvergeToSingleTimer`: 8 parallel `UpsertAsync` tasks for the same `ScheduleKey` produce strictly 1 row in `[sb].[RecurringSchedules]`, 0 deadlocks/exceptions, 1 dispatch per tick, and 0 leaked dialogs.
   - `MultiplePausedSchedulesAllowNullConversationHandles`: pauses 3 schedules concurrently verifying the filtered unique index allows multiple `NULL` handles cleanly.
   - `OriginIsolationProtectsManualAndGrpcSchedules`: creates a `Manual` schedule via `CreateManualAsync`, verifies duplicate `CreateManualAsync` throws `RecurringScheduleAlreadyExistsException`, verifies gRPC `UpsertAsync` throws `RecurringScheduleOriginConflictException` without modifying the `Manual` row, updates the `Manual` schedule via `UpdateManualAsync` verifying `IsPaused` and omitted payload/headers preservation, verifies `UpdateManualAsync` on a `Grpc` row throws `RecurringScheduleOriginConflictException`, and confirms `Pause`/`TriggerNow`/`Resume`/`Delete` succeed on both origins with 0 leaked dialogs.

## Verification Gate
1. `dotnet format ServiceBroker.Net.slnx --verify-no-changes`
2. `dotnet build ServiceBroker.Net.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`)
3. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`
4. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter "FullyQualifiedName~RecurringSchedulingIntegrationTests|FullyQualifiedName~MessageSchedulingIntegrationTests" --verbosity normal`
