# Wave 7 — Release Gate, 6-Package Audit & Parallel Dual Review

## Goal

Run the full Release gate and 6-package NuGet validation audit, obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #07.

> **No Live Browser E2E Step:** Feature #07 makes **zero** changes to `ServiceBroker.Net.Service`, `monitoring.html`, or the Management REST API, so Chrome DevTools MCP browser verification is not required.

---

## Step 1 — Release Build, Hygiene & 6-Package Audit

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.md`, `.props`, `.slnx`, and `.csproj` files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, and zero trailing whitespace.
3. Verify zero third-party broker or framework trademarks across the diff.
4. Run `dotnet format --verify-no-changes --no-restore`.
5. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
6. Pack all **6** packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (delete immediately after inspection), passing `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` and `-p:SagasMinVerVersionOverride=1.0.0-preview.1`:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   - `src/ServiceBroker.Net.Sagas/ServiceBroker.Net.Sagas.csproj`
   Inspect every `.nupkg` / `.nuspec` for bundled `README.md`, XML docs, and zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`, and zero `Testing` dependency inside `Sagas` or `EntityFrameworkCore`).
7. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
8. Run Release SQL integration pass (`SagaSqlIntegrationTests` plus relevant `Outbox`/`Scheduling` regression suites).

---

## Step 2 — Parallel Independent Dual Read-Only Review

Launch in parallel (both strictly read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-18`, C# 14 / .NET 10 standards, `CorrelateBy` SQL parameterization (`ParameterBox<T>`), `Optimistic`/`Pessimistic` concurrency & `ClearBufferedOutgoing()` duplicate-send prevention, `InboxConsumeFilter` + `SqlServerRetryingExecutionStrategy` transaction safety, schedule token header validation & stale-timeout discard, `CompositeEvent` bitmask idempotency, `Catch<TException>` non-swallow rules, `InMemorySagaRepository` lock/snapshot rollback, `SagaProbeList` wall-clock timeout (no `ManualTimeProvider` deadlock), bounded OTel metrics (`CorrelationId`-free tags), zero third-party trademarks, and test determinism.
- **`dotnet-clean-reviewer`:** Verify clean 6-package dependency direction (`Sagas` isolated from EF/`Testing`/`Service`, `EntityFrameworkCore` free of DB drivers), acyclic namespace DAGs, SOLID decomposition across `ServiceBrokerStateMachine` / `SagaMessageDispatcher` / `EntityFrameworkSagaRepository`, zero dead code or speculative abstractions, DI lifetimes (zero captive `DbContext`), naming, and maintainability.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers return **`PASS`** (`0` Blocker, `0` Major).

---

## Step 3 — Status Closure

1. Update `docs/fullfeature/7/README.md` status from `Draft (Ready for Approval & Implementation)` to `Implemented`.
2. Tag `docs/fullfeature/07-sagas-and-state-machines.md` with `[DONE]` and add the `Status` row (matching completed features).
3. Update `docs/fullfeature/README.md` row `#07` from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill artifacts (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) and zero temp folders (`artifacts/pack-check`).
5. Do **not** run `git commit` automatically; provide a concise one-line suggested commit message to the user.
