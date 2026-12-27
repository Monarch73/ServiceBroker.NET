# Wave 5 — Documentation, Package READMEs, Release Gate & Parallel Dual Review

## Goal
Update repository documentation and all affected NuGet package READMEs with NuGet-safe absolute GitHub URLs and zero third-party trademarks, execute the full `.NET 10` Release quality gate and 7-package `.nupkg` audit, obtain parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and close Feature #20 roadmap status.

## Part A — Dedicated Documentation & Package README Updates

Strictly preserve UTF-8 without BOM, pure LF (`\n`, zero CRLF), zero broken Markdown links, NuGet-safe absolute GitHub URLs (`https://github.com/Monarch73/ServiceBroker.NET/...`) in `src/*/README.md`, and **zero** third-party broker/scheduler brand names anywhere:

1. **Modify `README.md` (Repository Root):**
   - Update feature highlights & Architectural Comparison table to note zero-polling native SQL `BEGIN CONVERSATION TIMER` **recurring CRON scheduling** (`IRecurringMessageScheduler`, DST-safe timezones, misfire policies, idempotent multi-replica upserts, `Grpc` vs `Manual` origin isolation, and WebUI `Recurring Schedules` management including Create/Edit for manual schedules) and update the total `servicebroker.*` metric count (`46` -> `52`).
2. **Modify `docs/developer-guide.md`:**
   - Update the Namespace Quick Reference table (`ServiceBroker.Net.Messaging` -> `IRecurringMessageScheduler`, `CronExpression`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleHandle`, `RecurringScheduleKeyValidator`; `ServiceBroker.Net.Testing` -> `ITestHarness.RecurringScheduler`, `GetActiveRecurringScheduleCount()`).
   - Add a **Recurring CRON Scheduling (`IRecurringMessageScheduler`)** section with copy-pasteable examples covering:
     - Startup declaration (`cfg.AddRecurringSend<T>` / `cfg.AddRecurringPublish<T>`)
     - Runtime management (`UpsertRecurringSendAsync`, `UpsertRecurringPublishAsync`, `PauseRecurringAsync`, `ResumeRecurringAsync`, `TriggerRecurringNowAsync`, `DeleteRecurringAsync`)
     - 5-field vs 6-field CRON syntax, `@` macros, IANA/Windows `TimeZoneId`, DST behavior, and `RecurringMisfirePolicy` (`SkipMissed` vs `FireOnceIfMissed`)
     - Virtual-time `ITestHarness` + `FakeTimeProvider` unit testing snippet
3. **Modify `docs/configuration-and-security-reference.md`:**
   - Document `ServiceBroker:RecurringMisfireGracePeriod` (default `00:01:00`), `ServiceBroker:Management:DefaultRecurringPeekCount` (`50`), and `ServiceBroker:Management:MaxRecurringPeekCount` (`500`).
   - Document `ServiceBroker:Security:Grpc:Policies[i]:AllowManageRecurringSchedules` (glob patterns against `ScheduleKey`) and the dual-authorization rule on `UpsertRecurringSchedule` (`AllowManageRecurringSchedules` + `AllowScheduleSend`/`AllowSchedulePublish`).
   - Document the 7 Management REST API endpoints (`GET /api/v1/recurring`, `POST /api/v1/recurring`, `PUT /api/v1/recurring/{key}`, `/pause`, `/resume`, `/trigger`, `DELETE /{key}`), `RecurringScheduleOrigin` (`Grpc` vs `Manual` editability rules, `403`/`409`/`FailedPrecondition` cross-origin guards, redaction-safe partial `PUT`), RBAC tiers (`Viewer`/`Operator`/`PayloadReader`), `ReadOnlyMode` enforcement, `CanManageRecurringSchedules`, and WebUI `Recurring Schedules` panel (including Create/Edit modal for manual schedules only).
4. **Modify `docs/operations-runbook.md`:**
   - Document Schema v4 (`[sb].[RecurringSchedules]` including `[Origin]`, filtered unique index `UX_{schema}_RecurringSchedules_ConversationHandle`, listing index `IX_{schema}_RecurringSchedules_IsPaused_NextFireTimeUtc`).
   - Document zero-DDL production upgrade steps (re-export `GET /api/v1/topology/script?grantRole=sb_service_runtime` -> apply idempotently -> run `ProvisioningMode=ValidateOnly`).
   - Document `SET NEW_BROKER` behavior (schedule definitions preserved; active schedules re-armed automatically on broker startup), operational pause preservation across rolling deployments, and `Grpc` vs `Manual` ownership rules (preventing gRPC vs WebUI overwrite conflicts and preserving redacted payloads during manual edits).
   - Add structured log event IDs `2008`–`2016` and the 6 new `servicebroker.recurring.*` OpenTelemetry metrics.
5. **Modify Affected NuGet Package READMEs (NuGet-safe absolute GitHub URLs only):**
   - `src/ServiceBroker.Net.Abstractions/README.md`: document `IRecurringMessageScheduler`, `CronExpression`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleOrigin`, `RecurringScheduleHandle`, `RecurringScheduleKeyValidator`, `ServiceBrokerHeaders.Recurring*`, `ServiceBrokerDiagnostics`/`ServiceBrokerMetrics` recurring telemetry, and Management recurring DTOs (including `CreateManualRecurringScheduleRequest` and `UpdateManualRecurringScheduleRequest`).
   - `src/ServiceBroker.Net.Client/README.md`: add **Recurring CRON Scheduling (`IRecurringMessageScheduler`)** section covering singleton DI lifetime, `AddRecurringSend<T>` / `AddRecurringPublish<T>` startup registration, runtime lifecycle methods, and `EventId 9001`.
   - `src/ServiceBroker.Net.Testing/README.md`: add **Virtual-Time Recurring CRON Scheduling** section covering `harness.RecurringScheduler`, `harness.GetActiveRecurringScheduleCount()`, `TestHarnessOptions.RecurringMisfireGracePeriod`, and `FakeTimeProvider` DST/misfire testing.

## Part B — Full Deterministic Release Gate & 7-Package Audit

1. **SDK Pin Verification:**
   - Confirm `dotnet --version` starts with `10.` (matching `global.json` `10.0.401`).
2. **Formatting & Release Build:**
   - `dotnet format ServiceBroker.Net.slnx --verify-no-changes`
   - `dotnet build ServiceBroker.Net.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`)
3. **Full Test Execution:**
   - `dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`
   - `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`
   - `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter "FullyQualifiedName~RecurringSchedulingIntegrationTests|FullyQualifiedName~MessageSchedulingIntegrationTests" --verbosity normal`
4. **7-Package `.nupkg` & `.nuspec` Boundary Audit:**
   - Pack all 7 packable libraries (`Abstractions`, `Client`, `Testing`, `Sagas`, `Outbox.Abstractions`, `EntityFrameworkCore`, `Aspire.Hosting`) with `--configuration Release --no-build` and verify:
     - `EnablePackageValidation` passes with `0` warnings/errors.
     - `ServiceBroker.Net.Abstractions` has **0** external package dependencies.
     - `ServiceBroker.Net.Client` and `ServiceBroker.Net.Testing` have **0** `SqlClient`, **0** `EF Core`, **0** `Aspire.*`, and **0** third-party CRON NuGet dependencies.
     - Every `.nupkg` bundles its updated `README.md` and XML documentation file.
5. **Hygiene Audit:**
   - Automated scan confirming **zero** third-party brand names across all created/modified code, XML docs, UI, and Markdown files.
   - Automated check confirming pure UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, and zero broken relative/absolute Markdown links.
   - Confirm zero local agent files (`AGENTS.md`, `GEMINI.md`, `.agents/`, etc.) are modified or staged.

## Part C — Parallel Independent Read-Only Dual Review & Status Closure

1. Launch in parallel (both **read-only**, `EnableWriteTools: false`):
   - **`dotnet-reviewer`:** Verify `AC-1`–`AC-17`, `.NET 10` / C# 14 standards, DST & misfire correctness, SQL deadlock freedom, zero `WITH CLEANUP`, gRPC ACL dual-authorization, Management RBAC/CSRF/redaction, CSP integrity, and test coverage.
   - **`dotnet-clean-reviewer`:** Verify Clean Architecture dependency direction, `ArchitectureGuardTests` DAG invariants, SOLID/SRP/ISP cohesion, `RCS1060` (one top-level type per file), `IDE0130`/`IDE0161` file-scoped namespaces, zero duplication, and maintainability.
2. Resolve any Blocker or Major findings via `dotnet-implementer`, re-run the deterministic gate, and re-verify until both reviewers return **`PASS` (`0` Blocker, `0` Major)**.
3. **Status Closure:**
   - Mark `docs/fullfeature/20/README.md` as **Implemented**.
   - Mark `docs/fullfeature/20-recurring-cron-scheduling.md` and the Feature #20 row in `docs/fullfeature/README.md` as **Done**.
