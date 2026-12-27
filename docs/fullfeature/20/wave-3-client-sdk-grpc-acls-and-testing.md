# Wave 3 — Client SDK, gRPC ACLs, Aspire Wildcard Policy & `ITestHarness`

## Goal
Expose the 5 recurring gRPC RPCs with deny-by-default ACLs (`AllowManageRecurringSchedules` + target `AllowScheduleSend`/`AllowSchedulePublish`), wire `IRecurringMessageScheduler` and `AddRecurringSend<T>`/`AddRecurringPublish<T>` startup declarations in `ServiceBroker.Net.Client`, update `ServiceBroker.Net.Aspire.Hosting` wildcard ACLs, and deliver full virtual-time `FakeTimeProvider` recurring scheduling inside `ServiceBroker.Net.Testing` (`ITestHarness`).

## Files to Create / Modify

### Part A — gRPC Server Handlers & ACLs (`src/ServiceBroker.Net.Service/`)
1. **Modify `src/ServiceBroker.Net.Service/Configuration/EndpointAclRule.cs`:**
   - Add:
     ```csharp
     /// <summary>
     /// Gets or sets schedule key glob patterns (case-insensitive) allowed for recurring CRON schedule management
     /// (<c>UpsertRecurringSchedule</c>, <c>PauseRecurringSchedule</c>, <c>ResumeRecurringSchedule</c>,
     /// <c>TriggerRecurringSchedule</c>, and <c>DeleteRecurringSchedule</c>).
     /// Upserts additionally require <see cref="AllowScheduleSend"/> or <see cref="AllowSchedulePublish"/> for the target.
     /// </summary>
     public List<string> AllowManageRecurringSchedules { get; set; } = [];
     ```
2. **Modify `src/ServiceBroker.Net.Service/Configuration/BrokerSecurityOptionsValidator.cs`:**
   - In `ValidatePolicies`: add `ValidatePatternList(rule.AllowManageRecurringSchedules, i, nameof(EndpointAclRule.AllowManageRecurringSchedules), errors);`.
3. **Modify `src/ServiceBroker.Net.Service/Security/BrokerAclOperation.cs`:**
   - Add `ManageRecurringSchedule`.
4. **Modify `src/ServiceBroker.Net.Service/Security/EndpointAclEvaluator.cs`:**
   - In `RuleAllowsTarget`: `BrokerAclOperation.ManageRecurringSchedule => MatchesAny(rule.AllowManageRecurringSchedules, target, StringComparison.OrdinalIgnoreCase)`.
   - In `RuleHasAnyGrant`: `BrokerAclOperation.ManageRecurringSchedule => HasNonEmptyPattern(rule.AllowManageRecurringSchedules)`.
5. **Modify `src/ServiceBroker.Net.Service/Grpc/BrokerAuthorizationInterceptor.cs`:**
   - In `AuthorizeUnaryRequestAsync`:
     - `case UpsertRecurringScheduleRequest upsertRequest:`
       1. `_authorizer.Authorize(principal, BrokerAclOperation.ManageRecurringSchedule, upsertRequest.ScheduleKey);`
       2. Authorize the underlying dispatch target:
          - If `upsertRequest.OperationKind == ScheduledOperationKind.Send && upsertRequest.Message is not null`: `_authorizer.Authorize(principal, BrokerAclOperation.ScheduleSend, upsertRequest.Message.EndpointName);`
          - Else if `upsertRequest.OperationKind == ScheduledOperationKind.Publish && upsertRequest.Message is not null`: `AuthorizePublishMessage(principal, BrokerAclOperation.SchedulePublish, upsertRequest.Message);`
          - Else (malformed/missing operation kind or message): if `!_authorizer.HasAnyAllowRule(principal, BrokerAclOperation.ScheduleSend) && !_authorizer.HasAnyAllowRule(principal, BrokerAclOperation.SchedulePublish)`, call `_authorizer.Authorize(principal, BrokerAclOperation.ScheduleSend, target: null)` to fail closed before reaching handler validation.
     - `case RecurringScheduleKeyRequest keyRequest:`
       - `_authorizer.Authorize(principal, BrokerAclOperation.ManageRecurringSchedule, keyRequest.ScheduleKey);`
6. **Modify `src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs`:**
   - Inject `IRecurringScheduleService? recurringScheduleService = null` (or required via DI; `ServiceBrokerServiceExtensions` already registers it in Wave 2).
   - Implement the 5 unary RPC overrides (`UpsertRecurringSchedule`, `PauseRecurringSchedule`, `ResumeRecurringSchedule`, `TriggerRecurringSchedule`, `DeleteRecurringSchedule`):
     - Validate `request.Message is not null` on `UpsertRecurringSchedule`, map `RecurringMisfirePolicyProto` (`Unspecified`/`SkipMissed` -> `SkipMissed`, `FireOnceIfMissed` -> `FireOnceIfMissed`), map `ScheduledOperationKind` (`Send`/`Publish`), start service ingest `Activity` tagged with `ServiceBrokerRecurringScheduleKey`, delegate to `_recurringScheduleService` (setting `Origin = RecurringScheduleOrigin.Grpc`), map `RecurringScheduleOriginConflictException` to `StatusCode.FailedPrecondition`, and map `ServiceBrokerConfigurationException` / `MessageTooLargeException` / `MessageSerializationException` / `FormatException` / `ArgumentException` to `StatusCode.InvalidArgument`.
     - Map `Pause`/`Resume` to `RecurringScheduleActionResponse { Found, IsPaused, HasNextFireTime, NextFireUnixMs, Changed }`, `Trigger` to `TriggerRecurringScheduleResponse { Found, MessageId, TriggeredAtUnixMs }`, and `Delete` to `DeleteRecurringScheduleResponse { Deleted }`.

### Part B — Aspire Hosting Wildcard Policy Sync (`src/ServiceBroker.Net.Aspire.Hosting/`)
1. **Modify `src/ServiceBroker.Net.Aspire.Hosting/ServiceBrokerResourceBuilderExtensions.cs`:**
   - In `ApplyWildcardPolicy`: add `.WithEnvironment($"{prefix}AllowManageRecurringSchedules__0", "*")`.
2. **Modify `src/ServiceBroker.Net.Aspire.Hosting.Tests/ServiceBrokerHostingResourceTests.cs`:**
   - Assert `ServiceBroker__Security__Grpc__Policies__0__AllowManageRecurringSchedules__0 == "*"` when `allowAllOperations: true`.

### Part C — Client SDK (`src/ServiceBroker.Net.Client/`)
Respect layered namespace DAG (`Configuration -> Security/Root`, `Transport -> Configuration/Root`, `Runtime -> Configuration/Extensibility/Resilience/Transport/Root`) and `RCS1060` (one top-level type per file):

1. **Create internal transport DTOs in `src/ServiceBroker.Net.Client/Transport/`:**
   - `RecurringScheduleTransportRequest.cs` (`ScheduleKey`, `CronExpression`, `TimeZoneId`, `MisfirePolicy`, `OperationKind`, `Message`, `TimeToLiveMs`)
   - `RecurringScheduleTransportHandle.cs` (`ScheduleKey`, `NextFireTimeUtc`, `IsPaused`)
   - `RecurringScheduleTransportActionResult.cs` (`Found`, `IsPaused`, `NextFireTimeUtc`, `Changed`)
   - `RecurringScheduleTransportTriggerResult.cs` (`Found`, `MessageId`, `TriggeredAtUtc`)
2. **Modify `src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs`:**
   - Add:
     - `Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken);`
     - `Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken);`
     - `Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken);`
     - `Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken);`
     - `Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken);`
3. **Modify `src/ServiceBroker.Net.Client/Transport/GrpcProtoMapper.cs` & `GrpcBrokerTransport.cs`:**
   - Add proto mapping helpers and unary RPC calls via `ExecuteUnaryRpcAsync` with trace metadata and clean `GrpcRpcExceptionMapper` error contexts.
4. **Create `src/ServiceBroker.Net.Client/Runtime/RecurringMessageScheduler.cs`:**
   - Implements `IRecurringMessageScheduler` (registered **`Singleton`**).
   - Dependencies: `IBrokerGrpcTransport`, `ClientConfigurationSnapshot`, `MessageTypeRegistry`, `IMessageSerializer`, `TimeProvider?`.
   - On `UpsertRecurringSendAsync` / `UpsertRecurringPublishAsync`:
     - Validates `scheduleKey` (`RecurringScheduleKeyValidator.Validate`), `endpointName` (`ClientConfigurationValidator.ValidateEndpointName` for Send), `cronExpression` (`CronExpression.Parse`), `message` non-null, `options.TimeZoneId` (`CronExpression.ResolveTimeZone`), `options.MisfirePolicy` (`Enum.IsDefined`), `options.TimeToLive > TimeSpan.Zero` if specified, and user headers (non-empty keys, zero reserved `sb-` prefix).
     - Builds clean template `MessageEnvelope` (without ambient per-request `traceparent` so stale traces never repeat on future ticks; sets `MessageKind`, optional `PartitionKey`, user headers) and serializes via `IMessageSerializer` enforcing `MaxMessageSizeBytes`.
     - Calls `_transport.UpsertRecurringScheduleAsync(...)`, records `ServiceBrokerMetrics.RecordRecurringScheduleUpserted(Client)`, returns `RecurringScheduleHandle`.
   - On `PauseRecurringAsync` / `ResumeRecurringAsync` / `TriggerRecurringNowAsync` / `DeleteRecurringAsync`:
     - Validates `scheduleKey` (`RecurringScheduleKeyValidator.Validate`), invokes `_transport.*`, records client-side metrics (`Paused`/`Resumed`/`Deleted`), returns `bool` (`result.Found` for Pause/Resume, `result.Deleted` for Delete) or `Guid?` (`result.Found ? result.MessageId : null` for TriggerNow).
5. **Startup Declaration Helper (`src/ServiceBroker.Net.Client/Configuration/` & `Runtime/`):**
   - **Create `StartupRecurringScheduleDefinition.cs`** (`internal sealed record` holding `ScheduleKey`, `OperationKind`, `EndpointName`, `CronExpression`, `TimeZoneId`, `MisfirePolicy`, `PartitionKey`, `TimeToLive`, `Headers`, `Message`, `MessageClrType`).
   - **Modify `IServiceBrokerClientConfigurator.cs` & `ServiceBrokerClientConfigurator.cs`:**
     - Add `AddRecurringSend<TMessage>(string scheduleKey, string endpointName, string cronExpression, TMessage message, Action<RecurringScheduleOptions>? configure = null) where TMessage : class`
     - Add `AddRecurringPublish<TMessage>(string scheduleKey, string cronExpression, TMessage message, Action<RecurringScheduleOptions>? configure = null) where TMessage : class`
     - Validate fail-fast at configuration time (`ScheduleKey`, `EndpointName`, `CronExpression.Parse`, `CronExpression.ResolveTimeZone`, `TimeToLive`, reserved headers, duplicate `ScheduleKey` case-insensitively across declarations -> throws `ServiceBrokerConfigurationException`), and register `TMessage` in `MessageTypeRegistry`.
   - **Modify `ClientConfigurationSnapshot.cs`:** add optional `IReadOnlyList<StartupRecurringScheduleDefinition>? RecurringSchedules = null` (default `[]`).
   - **Modify `ServiceBrokerClientServiceCollectionExtensions.cs`:**
     - Register `services.TryAddSingleton<IRecurringMessageScheduler, RecurringMessageScheduler>();` (automatically registered with `AddServiceBrokerClient(...)`).
     - Pass `sp.GetRequiredService<IRecurringMessageScheduler>()` into `ServiceBrokerClientHostedService`.
   - **Modify `ServiceBrokerClientHostedService.cs`:**
     - Execute idempotent startup upserts for `_config.RecurringSchedules` in `StartAsync` **BEFORE** the `if (_config.Endpoints.Count == 0) return;` early return so producer-only hosts declare their recurring schedules on startup! Log `EventId 9001` (`RecurringSchedulesDeclaredOnStartup`, `Information`).

### Part D — In-Memory Test Harness (`src/ServiceBroker.Net.Testing/`)
Respect `Testing` namespace DAG (`Observation`/`Transport` -> `Root`, `Runtime` -> `Root`/`Observation`/`Transport`):
1. **Create `src/ServiceBroker.Net.Testing/Transport/InMemoryRecurringScheduler.cs`:**
   - Virtual-time recurring schedule engine driven strictly by `TimeProvider.CreateTimer` (`Lock _gate`, timer creation/disposal outside `_gate` to prevent synchronous `FakeTimeProvider` callback deadlocks — exact same lock discipline as `InMemoryMessageScheduler`).
   - Supports `Upsert` (preserving `IsPaused` on existing paused key!), `Pause`, `Resume`, `TriggerNow` (active or paused), `Delete`, `ActiveCount`, `DisposeAsync`.
   - Evaluates `CronExpression` + `TimeZoneInfo` + `RecurringMisfirePolicy` + `TestHarnessOptions.RecurringMisfireGracePeriod` (default `60s`) identically to `RecurringScheduleService`.
   - On fire/trigger: clones template `MessageEnvelope` with fresh UUIDv7 `MessageId`, fresh `CorrelationId`, fresh `SentAt`/`ExpiresAt` (from `TimeToLiveMs`), `sb-recurring-schedule-key`, and `sb-recurring-fire-time-utc`, then invokes `InMemoryBrokerState` dispatch callback (`EnqueueSentMessage` or `EnqueuePublishedMessage`) so `harness.Sent`, `harness.Published`, and `harness.Consumed` record every firing automatically!
2. **Modify `src/ServiceBroker.Net.Testing/TestHarnessOptions.cs`:**
   - Add `public TimeSpan RecurringMisfireGracePeriod { get; set; } = TimeSpan.FromSeconds(60);` (validated `> TimeSpan.Zero`).
3. **Modify `src/ServiceBroker.Net.Testing/Transport/InMemoryBrokerState.cs` & `InMemoryBrokerGrpcTransport.cs`:**
   - Wire the 5 recurring transport methods to `InMemoryRecurringScheduler` (enforcing `_sizeValidator.ValidateMessageSize(...)` on upsert).
   - Dispose `_recurringScheduler` in `InMemoryBrokerState.DisposeAsync`.
4. **Modify `src/ServiceBroker.Net.Testing/ITestHarness.cs`, `Runtime/ServiceBrokerTestHarness.cs`, and `ServiceBrokerTestHarnessServiceCollectionExtensions.cs`:**
   - Expose `IRecurringMessageScheduler RecurringScheduler { get; }` and `int GetActiveRecurringScheduleCount();` on `ITestHarness`.

### Part E — Unit & End-to-End gRPC Integration Tests
1. **Create `src/ServiceBroker.Net.Tests/Unit/RecurringScheduleAclTests.cs` (`[TestCategory(TestCategories.Unit)]`):**
   - `AllowManageRecurringSchedules` glob match (`nightly-*`) allow/deny.
   - `UpsertRecurringSchedule` denied if `AllowManageRecurringSchedules` matches BUT `AllowScheduleSend` (or `AllowSchedulePublish`) is missing; allowed only when BOTH match.
   - `Pause`/`Resume`/`Trigger`/`Delete` allowed when `AllowManageRecurringSchedules` matches and denied otherwise.
   - Empty/whitespace pattern rejected by `BrokerSecurityOptionsValidator`.
2. **Create `src/ServiceBroker.Net.Tests/Unit/TestHarnessRecurringSchedulingTests.cs` (`[TestCategory(TestCategories.Unit)]`):**
   - Zero-Docker `FakeTimeProvider` tests:
     - `UpsertRecurringSendAsync` & `UpsertRecurringPublishAsync` fire on schedule as `FakeTimeProvider.Advance(...)` steps across ticks, with distinct `MessageId`s and `sb-recurring-schedule-key`/`sb-recurring-fire-time-utc` headers.
     - `AddRecurringSend<T>` & `AddRecurringPublish<T>` execute automatically on `harness.StartAsync()` (including 0-endpoint producer host) and reject duplicate/invalid config fail-fast.
     - `PauseRecurringAsync` stops ticks; `TriggerRecurringNowAsync` fires once while paused; `ResumeRecurringAsync` resumes ticks; `DeleteRecurringAsync` removes schedule.
     - Upserting an existing paused schedule updates CRON/payload while preserving `IsPaused == true`.
     - `FakeTimeProvider` big jump (`Advance(TimeSpan.FromHours(5))`) tests `SkipMissed` (0 fires during jump, re-armed to next tick) vs `FireOnceIfMissed` (1 catch-up fire, re-armed to next tick).
     - Real DST spring-forward and fall-back ticks driven purely with `FakeTimeProvider` in milliseconds!
3. **Extend `src/ServiceBroker.Net.Tests/Integration/RecurringSchedulingIntegrationTests.cs`:**
   - Full Client -> gRPC (`ApiKey` auth + ACLs) -> `ServiceBroker.Net.Service` -> SQL Server -> Consumer end-to-end test verifying `AddRecurringSend<T>`, `IRecurringMessageScheduler` (`Upsert`, `Pause`, `TriggerNow`, `Resume`, `Delete`), ACL enforcement (`PermissionDenied` when missing `AllowScheduleSend` or `AllowManageRecurringSchedules`), cross-origin protection (`UpsertRecurringSchedule` targeting a `Manual` schedule returns `StatusCode.FailedPrecondition`, while gRPC `Pause`/`Resume`/`TriggerNow`/`Delete` with `AllowManageRecurringSchedules` succeed on both `Grpc` and `Manual` origins), and zero leaked dialogs.

## Verification Gate
1. `dotnet format ServiceBroker.Net.slnx --verify-no-changes`
2. `dotnet build ServiceBroker.Net.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`)
3. `dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`
4. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`
5. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter "FullyQualifiedName~RecurringSchedulingIntegrationTests" --verbosity normal`
