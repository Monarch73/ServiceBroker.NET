# Wave 1 — Public Contracts, Protobuf & Zero-Dependency DST-Safe CRON Evaluator

## Goal
Define all additive public recurring-scheduling contracts, headers, OpenTelemetry metrics/tags, Management DTOs, and the zero-dependency pure C# 14 `CronExpression` evaluator in `ServiceBroker.Net.Abstractions`, extend `protos/servicebroker/v1/broker.proto` with the 5 recurring RPCs, and verify exhaustive CRON + DST unit tests.

## Files to Create / Modify

### Part A — Messaging Contracts & CRON Evaluator (`src/ServiceBroker.Net.Abstractions/Messaging/`)
Strictly one file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, pure LF, full XML docs on all `public` APIs, **zero** new package references:

1. **Create `src/ServiceBroker.Net.Abstractions/Messaging/RecurringMisfirePolicy.cs`:**
   - `namespace ServiceBroker.Net.Messaging;`
   - `public enum RecurringMisfirePolicy`
     - `SkipMissed = 0` — Skip occurrences missed beyond the misfire grace period and advance to the next future tick.
     - `FireOnceIfMissed = 1` — Fire a single catch-up occurrence immediately when missed beyond the grace period, then advance to the next future tick.

2. **Create `src/ServiceBroker.Net.Abstractions/Messaging/RecurringScheduleHandle.cs`:**
   - `namespace ServiceBroker.Net.Messaging;`
   - `public sealed record RecurringScheduleHandle(string ScheduleKey, DateTimeOffset? NextFireTimeUtc, bool IsPaused);`

3. **Create `src/ServiceBroker.Net.Abstractions/Messaging/RecurringScheduleOrigin.cs`:**
   - `namespace ServiceBroker.Net.Messaging;`
   - `public enum RecurringScheduleOrigin`
     - `Grpc = 0` — Created and owned by versioned application code via gRPC (`IRecurringMessageScheduler`); immutable to edits from the Management API and WebUI.
     - `Manual = 1` — Created manually via the Management API or Monitoring WebUI; editable there and protected against accidental overwrite by gRPC upserts.

4. **Create `src/ServiceBroker.Net.Abstractions/Messaging/RecurringScheduleOptions.cs`:**
   - `namespace ServiceBroker.Net.Messaging;`
   - `public sealed class RecurringScheduleOptions`
     - `public const string DefaultTimeZoneId = "UTC";`
     - `public string TimeZoneId { get; set; } = DefaultTimeZoneId;`
     - `public RecurringMisfirePolicy MisfirePolicy { get; set; } = RecurringMisfirePolicy.SkipMissed;`
     - `public string? PartitionKey { get; set; }`
     - `public TimeSpan? TimeToLive { get; set; }`
     - `public IDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);`

5. **Create `src/ServiceBroker.Net.Abstractions/Messaging/IRecurringMessageScheduler.cs`:**
   - `namespace ServiceBroker.Net.Messaging;`
   - `public interface IRecurringMessageScheduler`
     - `Task<RecurringScheduleHandle> UpsertRecurringSendAsync<TMessage>(string scheduleKey, string endpointName, string cronExpression, TMessage message, Action<RecurringScheduleOptions>? configure = null, CancellationToken cancellationToken = default) where TMessage : class;`
     - `Task<RecurringScheduleHandle> UpsertRecurringPublishAsync<TMessage>(string scheduleKey, string cronExpression, TMessage message, Action<RecurringScheduleOptions>? configure = null, CancellationToken cancellationToken = default) where TMessage : class;`
     - `Task<bool> PauseRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);`
     - `Task<bool> ResumeRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);`
     - `Task<Guid?> TriggerRecurringNowAsync(string scheduleKey, CancellationToken cancellationToken = default);`
     - `Task<bool> DeleteRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);`

6. **Create `src/ServiceBroker.Net.Abstractions/Messaging/RecurringScheduleKeyValidator.cs`:**
   - `namespace ServiceBroker.Net.Messaging;`
   - `public static partial class RecurringScheduleKeyValidator`
   - `public const int MaxScheduleKeyLength = 128;`
   - `[GeneratedRegex("^[a-zA-Z0-9][a-zA-Z0-9._:\\-]{0,127}$", RegexOptions.CultureInvariant)]`
   - `public static string Validate(string? scheduleKey)`: trims? No — rejects leading/trailing whitespace, null/empty, length > 128, slashes, control chars, or characters outside `[a-zA-Z0-9._:-]` with `ServiceBrokerConfigurationException`.
   - `public static bool IsValid(string? scheduleKey)`

7. **Create `src/ServiceBroker.Net.Abstractions/Messaging/CronExpression.cs`:**
   - `namespace ServiceBroker.Net.Messaging;`
   - `public sealed class CronExpression`
   - Constants: `MaxExpressionLength = 128`, `MaxSearchYears = 100` (guards impossible calendar dates like `0 0 31 2 *` — Feb 31 returns `null` rather than looping forever!).
   - Properties:
     - `public string RawExpression { get; }`
     - `public bool HasSecondsField { get; }`
   - Static factory/parsing methods:
     - `public static CronExpression Parse(string expression)` — throws `ArgumentException` / `FormatException` with descriptive message on invalid input.
     - `public static bool TryParse(string? expression, [NotNullWhen(true)] out CronExpression? result)`
     - `public static TimeZoneInfo ResolveTimeZone(string? timeZoneId)` — defaults null/whitespace `"UTC"` -> `TimeZoneInfo.Utc`; calls `TimeZoneInfo.FindSystemTimeZoneById(timeZoneId.Trim())` (supports both IANA and Windows timezone IDs on .NET 10 across Linux and Windows); wraps `TimeZoneNotFoundException`/`InvalidTimeZoneException` into `ServiceBrokerConfigurationException`.
   - Supported syntax:
     - **5-field standard CRON:** `minute hour day-of-month month day-of-week` (seconds fixed at `0`).
     - **6-field CRON with leading seconds:** `second minute hour day-of-month month day-of-week`.
     - **Standard `@` macros:** `@yearly`/`@annually` (`0 0 1 1 *`), `@monthly` (`0 0 1 * *`), `@weekly` (`0 0 * * 0`), `@daily`/`@midnight` (`0 0 * * *`), `@hourly` (`0 * * * *`).
     - **Field expressions:** `*`, comma lists (`1,15,30`), ranges (`1-5`), steps (`*/5`, `1-10/2`, `5/15`), case-insensitive month names (`JAN`–`DEC`), case-insensitive day-of-week names (`SUN`–`SAT`), numeric `0` and `7` both mapped to Sunday (`0`).
     - **Validation:** Reject empty fields, non-numeric tokens, out-of-range bounds (`sec: 0..59`, `min: 0..59`, `hour: 0..23`, `dom: 1..31`, `month: 1..12`, `dow: 0..7`), inverted ranges (`5-2`), zero/negative steps (`*/0`), duplicate slashes, or token counts other than `5` or `6`.
     - **DOM/DOW semantics:** Standard POSIX CRON — if both day-of-month and day-of-week are restricted (neither is full wildcard `*`), a date matches if **either** DOM or DOW matches; if only one is restricted, that field must match.
   - Next occurrence calculation (`public DateTimeOffset? GetNextOccurrence(DateTimeOffset afterUtc, TimeZoneInfo timeZone)`):
     - Strictly greater than `afterUtc` (truncate sub-second component? Compute next whole-second wall-clock candidate strictly `> afterUtc.ToUniversalTime()`).
     - **Impossible dates** (e.g., `0 0 30 2 *` or `0 0 31 4 *`): return `null` cleanly within `MaxSearchYears` (never throw or hang; note Feb 29 leap year `0 0 29 2 *` DOES find the next leap year cleanly!).
     - **DST Spring-Forward (`timeZone.IsInvalidTime(localWallTime)`):**
       - Find the exact transition UTC instant by binary-searching the gap (resolution 1 second) or advancing from `localWallTime` to the first valid local instant after the gap (`transitionUtc`), returning `transitionUtc` when `transitionUtc > afterUtc`.
       - Because multiple in-gap ticks (e.g., `02:15`, `02:30`, `02:45` for `*/15 * * * *`) map to the same `transitionUtc`, when `afterUtc == transitionUtc` the search continues past the gap so `03:00` is never double-fired, while a daily `30 2 * * *` job fires once at `03:00` instead of skipping the day!
     - **DST Fall-Back (`timeZone.IsAmbiguousTime(localWallTime)`):**
       - Resolve `TimeSpan[] offsets = timeZone.GetAmbiguousTimeOffsets(localWallTime);` and pick the **first chronological occurrence** (`TimeSpan firstOffset = offsets.Max();`, i.e., daylight/earlier UTC instant `candidateUtc = new DateTimeOffset(localWallTime, firstOffset).ToUniversalTime()`).
       - If `candidateUtc > afterUtc`, return `candidateUtc`.
       - If `candidateUtc <= afterUtc` (meaning the first occurrence already fired and we are now in the repeated hour), **do NOT** return the second/standard offset for the same local wall-clock instant — continue searching forward to the next distinct local wall-clock match so the schedule NEVER double-fires during fall-back!

### Part B — Headers, Diagnostics, Metrics & Management DTOs (`src/ServiceBroker.Net.Abstractions/`)
1. **Modify `src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs`:**
   - Add:
     - `public const string RecurringScheduleKey = "sb-recurring-schedule-key";`
     - `public const string RecurringFireTimeUtc = "sb-recurring-fire-time-utc";`
2. **Modify `src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs`:**
   - Add to `Tags`:
     - `public const string ServiceBrokerRecurringScheduleKey = "servicebroker.recurring.schedule_key";`
     - `public const string ServiceBrokerRecurringTriggerKind = "servicebroker.recurring.trigger_kind";`
   - Add nested static class `RecurringTriggerKinds`:
     - `public const string Timer = "timer";`
     - `public const string Manual = "manual";`
     - `public const string MisfireCatchup = "misfire_catchup";`
   - Add to `Operations`:
     - `public const string UpsertRecurringSchedule = "upsert_recurring_schedule";`
     - `public const string PauseRecurringSchedule = "pause_recurring_schedule";`
     - `public const string ResumeRecurringSchedule = "resume_recurring_schedule";`
     - `public const string TriggerRecurringSchedule = "trigger_recurring_schedule";`
     - `public const string DeleteRecurringSchedule = "delete_recurring_schedule";`
     - `public const string FireRecurringSchedule = "fire_recurring_schedule";`
3. **Modify `src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs`:**
   - Add bounded-cardinality counters & static `Record*` helpers (NEVER attach unbounded `ScheduleKey` as a metric tag — use `MessagingDestinationName` and bounded `ServiceBrokerRecurringTriggerKind` / `ServiceBrokerComponent`):
     - `servicebroker.recurring.upserted` (`RecordRecurringScheduleUpserted(string component)`)
     - `servicebroker.recurring.fired` (`RecordRecurringScheduleFired(string destinationOrMessageType, string triggerKind)`)
     - `servicebroker.recurring.misfires_skipped` (`RecordRecurringScheduleMisfireSkipped(string destinationOrMessageType)`)
     - `servicebroker.recurring.paused` (`RecordRecurringSchedulePaused(string component)`)
     - `servicebroker.recurring.resumed` (`RecordRecurringScheduleResumed(string component)`)
     - `servicebroker.recurring.deleted` (`RecordRecurringScheduleDeleted(string component)`)
4. **Create Management DTOs (`src/ServiceBroker.Net.Abstractions/Management/`):**
   - `RecurringScheduleDto.cs` (all metadata columns including `RecurringScheduleOrigin Origin`, plus `Headers`, `Payload`, `PayloadRedacted` matching `ScheduledMessageDto` redaction conventions).
   - `RecurringSchedulesResponse.cs` (`PayloadInspectionEnabled`, `Count`, `TotalCount`, `ActiveCount`, `PausedCount`, `Schedules`).
   - `RecurringScheduleActionResponse.cs` (`ScheduleKey`, `IsPaused`, `NextFireTimeUtc`, `Changed`).
   - `TriggerRecurringScheduleResponse.cs` (`ScheduleKey`, `MessageId`, `TriggeredAtUtc`).
   - `DeleteRecurringScheduleResponse.cs` (`ScheduleKey`, `Deleted`).
   - `CreateManualRecurringScheduleRequest.cs` (`ScheduleKey`, `CronExpression`, `TimeZoneId`, `MisfirePolicy`, `OperationKind`, `TargetEndpoint`, `MessageType`, `MessageTypes`, `PartitionKey`, `TimeToLiveMs`, `Headers`, `Payload`).
   - `UpdateManualRecurringScheduleRequest.cs` (same fields except `ScheduleKey` comes from route `{key}`; `Payload` (`JsonElement?`) and `Headers` (`IReadOnlyDictionary<string, string>?`) are nullable/optional — when `null`, the server preserves the existing stored values verbatim so redacted payloads are never clobbered).
5. **Modify `src/ServiceBroker.Net.Abstractions/Management/ManagementCapabilitiesDto.cs`:**
   - Append trailing defaulted parameter `bool CanManageRecurringSchedules = false` (preserves source compatibility with all existing positional callers).
6. **Modify `src/ServiceBroker.Net.Abstractions/Management/PipelineOverviewDto.cs`:**
   - Append trailing defaulted parameter `long ActiveRecurringScheduleCount = 0` (preserves source compatibility with all existing positional callers).

### Part C — Protobuf Contract (`protos/servicebroker/v1/broker.proto`)
Add strictly additive RPCs on `BrokerService`:
- `rpc UpsertRecurringSchedule (UpsertRecurringScheduleRequest) returns (UpsertRecurringScheduleResponse);`
- `rpc PauseRecurringSchedule (RecurringScheduleKeyRequest) returns (RecurringScheduleActionResponse);`
- `rpc ResumeRecurringSchedule (RecurringScheduleKeyRequest) returns (RecurringScheduleActionResponse);`
- `rpc TriggerRecurringSchedule (RecurringScheduleKeyRequest) returns (TriggerRecurringScheduleResponse);`
- `rpc DeleteRecurringSchedule (RecurringScheduleKeyRequest) returns (DeleteRecurringScheduleResponse);`

Add strictly additive enum & messages:
- `enum RecurringMisfirePolicyProto` (`UNSPECIFIED = 0`, `SKIP_MISSED = 1`, `FIRE_ONCE_IF_MISSED = 2`)
- `message UpsertRecurringScheduleRequest` (`schedule_key = 1`, `cron_expression = 2`, `time_zone_id = 3`, `misfire_policy = 4`, `operation_kind = 5`, `message = 6`, `time_to_live_ms = 7`)
- `message UpsertRecurringScheduleResponse` (`schedule_key = 1`, `next_fire_unix_ms = 2`, `has_next_fire_time = 3`, `is_paused = 4`)
- `message RecurringScheduleKeyRequest` (`schedule_key = 1`)
- `message RecurringScheduleActionResponse` (`found = 1`, `is_paused = 2`, `next_fire_unix_ms = 3`, `has_next_fire_time = 4`, `changed = 5`)
- `message TriggerRecurringScheduleResponse` (`found = 1`, `message_id = 2`, `triggered_at_unix_ms = 3`)
- `message DeleteRecurringScheduleResponse` (`deleted = 1`)

### Part D — Exhaustive Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
1. **Create `src/ServiceBroker.Net.Tests/Unit/CronExpressionTests.cs` (`[TestCategory(TestCategories.Unit)]`):**
   - 5-field & 6-field parsing (`*/5 * * * *`, `*/10 * * * * *`, `0 2 * * 1-5`, `0 0 1,15 * *`, `0 9 * JAN,JUN MON-FRI`, `0 0 * * 7` == `0 0 * * 0`).
   - All `@` macros (`@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, `@hourly`).
   - POSIX DOM + DOW OR semantics (`0 0 15 * MON` matches both the 15th AND Mondays).
   - Leap year (`0 0 29 2 *` advances from `2025-01-01` -> `2028-02-29`) and impossible date (`0 0 31 2 *` returns `null` without hanging).
   - Invalid expressions rejected (empty, > 128 chars, 4 fields, 7 fields, out-of-range values, inverted range `10-5`, `*/0`, unknown month/day name).
   - **DST Spring-Forward tests** (real IANA `America/New_York` & `Europe/Berlin` AND Windows `Eastern Standard Time`):
     - `30 2 * * *` across `2026-03-08` (`America/New_York`, clocks jump `02:00 -> 03:00`) fires once at `2026-03-08T07:00:00Z` (`03:00 EDT`) — day NOT skipped — then next day at `2026-03-09T06:30:00Z` (`02:30 EDT`).
     - `*/15 * * * *` across spring-forward gap coalesces cleanly to `03:00 EDT` and advances to `03:15 EDT` with zero duplicate `03:00` fire.
   - **DST Fall-Back tests** (real IANA `America/New_York` & `Europe/Berlin` AND Windows `Eastern Standard Time`):
     - `30 1 * * *` across `2026-11-01` (`America/New_York`, `01:00..01:59` occurs twice): fires ONCE at `2026-11-01T05:30:00Z` (`01:30 EDT`), and calling `GetNextOccurrence` after `05:30:00Z` skips the repeated `06:30:00Z` (`01:30 EST`) and returns `2026-11-02T06:30:00Z` (`01:30 EST` next day).
     - `*/30 * * * *` across fall-back fires `01:00 EDT (05:00Z)` -> `01:30 EDT (05:30Z)` -> `02:00 EST (07:00Z)` with zero duplicate `01:00`/`01:30` fires.
   - `ResolveTimeZone` resolves `"UTC"`, IANA `"Europe/Berlin"`, Windows `"Eastern Standard Time"`, and throws `ServiceBrokerConfigurationException` on invalid timezone ID.
2. **Create `src/ServiceBroker.Net.Tests/Unit/RecurringScheduleKeyValidatorTests.cs` (`[TestCategory(TestCategories.Unit)]`):**
   - Valid keys (`nightly-billing`, `orders.reconcile:v1`, `cleanup_1`, 128-char boundary) and invalid keys (null, empty, whitespace, 129 chars, leading `-`/`.`, `/`, `\`, `?`, `#`, control chars).

## Verification Gate
1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format ServiceBroker.Net.slnx --verify-no-changes`
3. `dotnet build ServiceBroker.Net.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal` (confirming `CronExpressionTests`, `RecurringScheduleKeyValidatorTests`, and `ArchitectureGuardTests` pass).
