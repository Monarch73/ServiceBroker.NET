# Wave 6 — Release Gate, 5-Package Audit, Parallel Dual Review & Status Closure

## Goal

Run the full Release deterministic gate and 5-package `.nupkg`/`.nuspec` validation audit, execute Release unit and SQL Server integration tests, obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #09.

> Note: Feature #09 does **not** modify `WebUi/monitoring.html` or the Management REST API, so no Live Browser E2E step is required (unlike Feature #06 and Feature #08).

---

## Step 1 — Release Build, Hygiene & 5-Package Audit

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.md`, `.proto`, `.props`, and `.csproj` files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), and end with a single trailing LF.
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Pack all 5 packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (delete immediately after inspection), passing `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` for the two outbox packages:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   Inspect every `.nupkg` / `.nuspec` (`<dependency id="..." />`) for bundled `README.md`, XML docs, and zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`, `Microsoft.AspNetCore.Authentication.*`). Delete `artifacts/pack-check` after verifying.
6. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
7. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 60s --filter FullyQualifiedName~FaultEventsAndObserversSqlIntegrationTests`.

---

## Step 2 — Parallel Independent Dual Read-Only Review

Invoke in parallel (`EnableWriteTools: false`):
- `dotnet-reviewer`: spec compliance (`AC-1`–`AC-16`), C# 14 / `.NET 10` standards, concurrency & observer thread safety, SQL transaction atomicity, `fault_publishes` spoofing & ACL security, secret redaction, test quality.
- `dotnet-clean-reviewer`: Clean Code, SOLID, DRY, `BrokerObserverRegistry`/`BrokerObserverHub` separation, `IBrokerAuthorizer.AuthorizeFaultPublish` boundary, namespace DAG compliance, maintainability.

If either returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding:
1. Consolidate findings and send to `dotnet-implementer` to fix.
2. Re-run Step 1 deterministic gates.
3. Re-submit to every reviewer that returned `CHANGES_REQUESTED` (max 3 rounds) until both return `PASS` (`0` Blocker, `0` Major).

---

## Step 3 — Status Closure

1. Update [`docs/fullfeature/9/README.md`](./README.md) status to `Implemented`.
2. Update [`docs/fullfeature/09-fault-events-and-lifecycle-observers.md`](../09-fault-events-and-lifecycle-observers.md) title/status to `[DONE]`.
3. Update [`docs/fullfeature/README.md`](../README.md) row `#09` to `**Done**`.
4. Verify clean `git status` (zero forbidden local agent/skill files, zero `artifacts/pack-check` directory). Do **not** run `git commit` automatically; present a concise suggested commit message to the user.
