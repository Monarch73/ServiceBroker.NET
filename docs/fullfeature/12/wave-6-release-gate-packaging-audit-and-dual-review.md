# Wave 6 — Release Gate, 5-Package Audit & Parallel Dual Review

## Goal

Run the full Release gate and 5-package NuGet validation audit, obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #12.

> **No Live Browser E2E Step:** Feature #12 makes **zero** WebUI (`monitoring.html`) or Management REST API changes, so Chrome DevTools MCP browser verification is not required.

---

## Step 1 — Release Build, Hygiene & 5-Package Audit

1. Confirm `dotnet --version` starts with `10.`.
2. Verify all modified/added `.cs`, `.proto`, `.md`, `.props`, and `.csproj` files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, and zero trailing whitespace.
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Pack all 5 packable libraries in `Release` (`--no-build`) into `artifacts/pack-check` (delete immediately after inspection), passing `-p:OutboxMinVerVersionOverride=1.0.0-preview.1` for the two outbox packages:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`
   - `src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj`
   - `src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`
   Inspect every `.nupkg` / `.nuspec` for bundled `README.md`, XML docs, and zero forbidden dependencies (`SqlClient`, `Npgsql`, `Sqlite`, `Service`, `TestBench`, `MinVer`, `Roslynator`, and zero `Microsoft.AspNetCore.Authentication.*`).
6. Run `dotnet test --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
7. Run Release SQL integration pass (`BatchConsumerSqlIntegrationTests`, `TemporaryEndpointsSqlIntegrationTests`, `FaultEventsAndObserversSqlIntegrationTests`).

---

## Step 2 — Parallel Independent Dual Read-Only Review

Launch in parallel (both strictly read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-16`, C# 14 / .NET 10 standards, concrete `Batch<TMessage>` contract (`CA1715`/`IDE1006`), `allow_pipelined_batch_delivery = 7` + `SAVE TRANSACTION sb_msg_i` rollback safety, `MaxClientCreditsPerStream` fail-fast check, per-item pre-batch isolation, `DeliveryLeaseHeartbeater` lifecycle, disconnect abort safety, `KillSwitchCoordinator` exact credit accounting, atomic last-item outgoing buffer semantics, `PublishFaults` + observer wiring, bounded OTel metrics (`"tmp:*"` safe) & `ActivityLink` cap, zero third-party trademarks, and test determinism.
- **`dotnet-clean-reviewer`:** Verify SOLID principles, shared settlement/heartbeat helpers between single and batch paths (no duplication), clean per-stream isolation in `StreamBatchCoordinator`/`BatchDeliveryCollector`, zero new namespaces or DAG edge changes (`Client` acyclic DAG & `EndpointReceiveCoordinator` constructor count `8`), DI lifetimes, naming, and maintainability.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers return **`PASS`** (`0` Blocker, `0` Major).

---

## Step 3 — Status Closure

1. Update `docs/fullfeature/12/README.md` status from `Draft (Ready for Implementation)` to `Implemented`.
2. Tag `docs/fullfeature/12-batch-consumers.md` with `[DONE]` and add the `Status` row (matching Features #01–#10).
3. Update `docs/fullfeature/README.md` row `#12` from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill artifacts (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) and zero temp folders (`artifacts/pack-check`).
5. Do **not** run `git commit` automatically; provide a concise one-line suggested commit message to the user.
