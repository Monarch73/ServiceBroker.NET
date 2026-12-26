# Wave 6 — Release Gate, Artifact Validation & Parallel Dual Review

## Goal
Run the full `.NET 10` Release gate, validate all 6 packable NuGet packages, validate all DevOps/observability/Aspire/benchmark/documentation artifacts, obtain parallel independent read-only dual review sign-off (`0` Blocker, `0` Major), and close Feature #19.

## Step 1 — Deterministic `.NET 10` Release Gate & 6-Package Audit
1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`.
3. Run `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Pack all 6 packable libraries in `Release` (`--no-build`) into temporary `artifacts/pack-check` (delete immediately after inspection):
   - `ServiceBroker.Net.Abstractions`
   - `ServiceBroker.Net.Client`
   - `ServiceBroker.Net.Testing`
   - `ServiceBroker.Net.Outbox.Abstractions`
   - `ServiceBroker.Net.Sagas`
   - `ServiceBroker.Net.EntityFrameworkCore`
   Verify every `.nupkg` bundles its updated `README.md` (with zero "Upcoming NuGet" text!), XML docs, trademark-free `<tags>`, and zero forbidden dependencies (`TestBench`, `Service`, DB drivers, `MinVer`, `Roslynator`).
5. Run `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (confirm all 908+ tests pass, including `ArchitectureGuardTests` and `TestBenchBenchmarkUnitTests`).

## Step 2 — DevOps, Aspire, Observability & Hygiene Artifact Validation
1. **Helm Chart:** Run `helm lint deploy/helm/servicebroker` and `helm template` (defaults + hardened overlay) — or full YAML structural check if `helm` binary is unavailable.
2. **Observability Pack:** Parse `deploy/observability/grafana-dashboard-servicebroker.json` and `deploy/observability/prometheus-alerts-servicebroker.yml`, run `promtool check rules` if installed, and assert 100% of `servicebroker_*` identifiers match the verified 46-instrument inventory.
3. **`.NET Aspire` Sample:** Run `dotnet build samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`).
4. **Benchmarks:** Verify `benchmarks/run-benchmarks.ps1` syntax (`[System.Management.Automation.Language.Parser]::ParseFile`), `benchmarks/run-benchmarks.sh` syntax (`bash -n` if available), and confirm `docs/benchmarks.md` + `README.md` benchmark tables match and include date + hardware/SQL specs.
5. **Visual Assets:** Confirm all 4 PNGs under `docs/assets/` exist, are non-empty, `< 300 KB` each, and `social-preview.png` is `1280x640`.
6. **Trademark, Link & Encoding Audit:**
   - Zero third-party trademarks outside `docs/migration-from-amqp-brokers.md` (which contains the exact 1-line disclaimer).
   - Zero broken relative links/image references across all Markdown docs.
   - Pure UTF-8 (no BOM), LF (`\n`, zero CRLF), single trailing LF across all added/modified text files.

## Step 3 — Parallel Independent Dual Read-Only Review
Launch in parallel (both strictly read-only, `EnableWriteTools: false`):
- **`dotnet-reviewer`:** Verify `AC-1`–`AC-18`, `.NET 10` / C# 14 standards on `TestBench` benchmark additions & Aspire sample, SHA-pinned workflow security, `--latest=false` correctness, Dockerfile `$BUILDPLATFORM` + non-root safety, Helm securityContext/`NetworkPolicy`/verified env vars, 100% verified PromQL/Grafana metric names, trademark safety, and test determinism.
- **`dotnet-clean-reviewer`:** Verify clean separation of `samples/ServiceBroker.Net.Aspire/` from `ServiceBroker.Net.slnx`, clean single-responsibility `TestBenchBenchmarkRunner` & `BenchmarkPercentileCalculator`, zero duplication between `README.md` and extracted `docs/`, clarity of `SECURITY.md` & `docs/migration-from-amqp-brokers.md`, and zero dead/stale files.

Run up to 3 fix-and-reverify rounds via `dotnet-implementer` until **both** reviewers return **`PASS`** (`0` Blocker, `0` Major).

## Step 4 — Status Closure
1. Update `docs/fullfeature/19/README.md` status to `Implemented`.
2. Tag `docs/fullfeature/19-github-and-devops-adoption.md` with `[DONE]` and add the `Status` row.
3. Update `docs/fullfeature/README.md` row `#19` from `Planned` to `**Done**`.
4. Verify `git status` contains zero local agent/skill files (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) and zero temp folders (`artifacts/pack-check`).
5. Do **not** run `git commit` automatically; present a concise suggested commit message plus a reminder of `docs/github-metadata-checklist.md` external `gh`/UI steps.
