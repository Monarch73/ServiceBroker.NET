# Wave 7 — Packaging Audit, Full Deterministic Gate & Parallel Dual Review

## Goal

Perform final Release build, package-validation (`<EnablePackageValidation>true</EnablePackageValidation>`) verification across all 5 packable NuGet packages, LF/XML-doc/README hygiene checks, full test verification, and independent parallel dual read-only code & architecture review before marking Feature #03 **Done**.

---

## Step 1 — Deterministic Quality, Packaging & Hygiene Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.proto`, `.md`, `.html`, `.props`, and `.csproj` files are UTF-8 without BOM, LF (`\n`, zero CRLF), and end with a trailing LF.
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)` — enforces `GenerateDocumentationFile=true` XML doc completeness and `TreatWarningsAsErrors=true`).
5. Pack all 5 packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (deleted after inspection), using `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` for the two outbox packages:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   Inspect every `.nupkg` / `.nuspec` (`<dependency id="..." />` elements specifically) for `README.md`, XML docs, and zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`).
6. Run `dotnet test --configuration Release --no-build --filter TestCategory=Unit`.
7. If Docker is available, run real SQL Server integration tests (`MessageSchedulingIntegrationTests`, `TopologyProvisioningIntegrationTests`, `SqlServerOutboxInboxIntegrationTests`, `Phase12ProductionReadinessIntegrationTests`).

---

## Step 2 — Parallel Independent Dual Read-Only Review

Launch in parallel (both read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-15`, C# 14 / .NET 10 standards, clean interface evolution (`IBus`, `ConsumeContext`, `PipelineOverviewDto`, `ITestHarness`), PK-first cancel-vs-fire race safety, zero `WITH CLEANUP`, zero table polling, 3-stage `OutboxMessageScheduler<TDbContext>` cancellation, `TimeProvider` & `CancellationToken` flow, `NFR-011` payload redaction, and test determinism.
- **`dotnet-clean-reviewer`:** Verify SOLID principles, DRY (`ManagementHeaderSanitizer` extraction, shared `SqlQueueReceiveLoop`, thin `ScopedMessageScheduler`), layered namespace DAGs (incl. `ServiceBroker.Net.EntityFrameworkCore`), required non-null DI lifetimes, and maintainability.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers sign off with **`0` Blocker, `0` Major**.

---

## Step 3 — Status Closure

1. Update `docs/fullfeature/3/README.md` status from `Draft` to `Implemented`.
2. Tag `docs/fullfeature/03-message-scheduling.md` with `[DONE]` and add the `Status` row (matching Features #01 and #02).
3. Update `docs/fullfeature/README.md` row `#03` status from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill artifacts (`AGENTS.md`, `GEMINI.md`, `.agents/`, etc.) and zero temp folders. Do NOT run `git commit` automatically; provide a concise one-line suggested commit message to the user.
