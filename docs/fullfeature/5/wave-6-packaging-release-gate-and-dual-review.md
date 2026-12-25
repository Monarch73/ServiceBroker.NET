# Wave 6 — Final Release Gate, 5-Package Audit, Dual Review & Roadmap Closure

## Goal

Run the full Release verification gate and 5-package NuGet validation audit, verify the real SQL Server Kill Switch E2E smoke test and regression suite in `Release`, obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #05 (completing the entire **`v2.1` Adoption Essentials** wave).

---

## Step 1 — Release Build, Hygiene & 5-Package Audit

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.md`, `.props`, and `.csproj` files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), end with a trailing LF, and have zero trailing whitespace.
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Pack all 5 packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (delete immediately after inspection), passing `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` for the two outbox packages:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   Inspect every `.nupkg` / `.nuspec` (`<dependency id="..." />`) verifying bundled `README.md`, XML docs, and zero forbidden/unexpected dependencies (specifically zero `System.Threading.RateLimiting`, `SqlClient`, `Npgsql`, `Sqlite`, `ServiceBroker.Net.Service`, `TestBench`, `MinVer`, `Roslynator`, or `Microsoft.AspNetCore.Authentication.*` in `ServiceBroker.Net.Client.nuspec` or other packages).
6. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
7. When Docker is online, run `dotnet test --configuration Release --no-build --filter "FullyQualifiedName~ResilienceKillSwitchSqlIntegrationTests|FullyQualifiedName~GrpcSecuritySqlIntegrationTests|FullyQualifiedName~MessageSchedulingIntegrationTests"`.

---

## Step 2 — Parallel Independent Dual Read-Only Review

Launch in parallel (both strictly read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-16`, C# 14 / .NET 10 standards, `KillSwitchCoordinator` credit accounting / straggler isolation / timer safety (no `Lock` across `await`, no unguarded `async void`), `CreditWindow.InitialCredits` invariant, `ActiveGrpcStreams` `IsStreamActiveState` gauge safety, `EndpointRateLimiter` `TimeProvider` determinism & cancellation cleanup, `CircuitBreakerGate` single-probe semantics & `AsyncServiceScope` ordering, DI filter registration fix, health check `Paused`/`Degraded` reporting, and test determinism.
- **`dotnet-clean-reviewer`:** Verify SOLID principles, DRY (`ExceptionFilterMatcher` reuse across Retry/KillSwitch/CircuitBreaker), `ServiceBroker.Net.Client` layered DAG (`Resilience` isolation), zero extra NuGet packages, DI lifetimes, `IDE0130`/`IDE0161`/`RCS1060`, `PascalCase` `const`/`static readonly`, full XML docs, and test structure.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers sign off with **`PASS`** (`0` Blocker, `0` Major).

---

## Step 3 — Status Closure

1. Update `docs/fullfeature/5/README.md` status from `Draft (Ready for Implementation)` to `Implemented`.
2. Tag `docs/fullfeature/05-resilience-kill-switch-and-rate-limiting.md` with `[DONE]` and add the `Status` row (matching Features #01–#04 and #06).
3. Update `docs/fullfeature/README.md` row `#05` from `Planned` to `**Done**`.
4. Verify `artifacts/pack-check` does not exist and `git status --short` contains zero local agent/skill artifacts (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`).
5. Do **not** run `git commit` automatically; provide a concise one-line suggested commit message to the user.
