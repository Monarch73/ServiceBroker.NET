# Wave 4: Static Cleanliness, Full Deterministic Gate & Independent Dual Review

- **Execution Order:** Wave 4 of 4 (runs after Waves 1–3 are complete).
- **Subagents:** Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the full deterministic gate passes.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-client-minors.md`](./wave-1-client-minors.md), [`wave-2-service-core-minors.md`](./wave-2-service-core-minors.md), and [`wave-3-service-webui-health-and-contracts.md`](./wave-3-service-webui-health-and-contracts.md).

---

## Step 1: Static Cleanliness & LF Verification Checklist

1. `RetryConfiguratorImpl.cs` and `DelayedRedeliveryConfiguratorImpl.cs` no longer exist; `RetryConfigurator.cs` and `DelayedRedeliveryConfigurator.cs` exist.
2. `ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes` remains a `public static int` property.
3. `src/ServiceBroker.Net.Service/WebUi/monitoring.html` exists as `<EmbeddedResource>` with zero `DEAD_LETTER_REASONS`.
4. Zero `Microsoft.Data.SqlClient` imports across `Broker/`, `Grpc/`, `Management/`, and `Health/`.
5. `ArchitectureGuardTests` (`ServiceInternalNamespacesHaveZeroCircularDependencies`, `ServiceInternalNamespacesRespectLayeredDependencyRules`, `RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup`) pass cleanly with `MonitoringWebUiEndpoints.cs` allowlist removed.
6. Zero CRLF bytes (`0x0D 0x0A`) and trailing LF (`0x0A`) on every created/modified `.cs`, `.html`, `.csproj`, and `.md` file.

---

## Step 2: Full Sequential `.NET 10` Quality Gate

Run **sequentially** (never run `build` and `test` concurrently):
1. `dotnet --version` → `10.0.401`
2. Plain `dotnet restore` (with default `NuGetAudit` enabled; zero `NU1903`)
3. `dotnet format --verify-no-changes --no-restore` → exit `0`
4. `dotnet build --no-restore` → `Build succeeded. 0 Warning(s), 0 Error(s)`
5. `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` into `obj/pack-check`, then delete `obj/pack-check`
6. Complete `dotnet test --no-build --verbosity normal` (Unit + SQL Server Integration + `Perf01`–`Perf07` + Containerized `E2E01`–`E2E05`)

---

## Step 3: Parallel Independent Read-Only Reviews

Invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`, `Workspace: "inherit"`), providing:
- All 5 Batch 5 plan files under `docs/plans/batch5-round3-minor-polish/`
- [`docs/todo5.md`](../../todo5.md)
- [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Static cleanliness output, `git status --short`, and complete gate + test counts.

---

## Step 4: Fix Loop (Max 3 Rounds) & Wrap-Up

1. If either reviewer returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding in Batch 5 scope, run sequential `dotnet-implementer` (`Workspace: "inherit"`), re-run format/build/pack/tests, and re-submit via `send_message` (max 3 rounds).
2. Leave the working tree uncommitted (`git commit` is never run by agents), verify zero unintended edits to `AGENTS.md`/`.agents/` and zero leftover `obj/pack-check`, and present a concise final summary with clickable `file://` links, exact test counts, dual verdicts, and a suggested one-line git commit message.
