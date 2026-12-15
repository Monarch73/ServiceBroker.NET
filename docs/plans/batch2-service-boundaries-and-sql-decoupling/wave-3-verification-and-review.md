# Wave 3: Static Cleanliness, Full Deterministic Gate & Independent Dual Review

- **Execution Order:** Wave 3 of 3 (runs after Waves 1 & 2 are complete).
- **Subagents:** Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the full deterministic gate passes.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-service-namespace-dag-and-defaults.md`](./wave-1-service-namespace-dag-and-defaults.md), and [`wave-2-service-sqlclient-decoupling-and-stores.md`](./wave-2-service-sqlclient-decoupling-and-stores.md).

---

## Step 1: Static Cleanliness Verification Checklist

Run targeted checks across `src/` (excluding `bin/` and `obj/`):
1. **File migrations & deletions:**
   - `src/ServiceBroker.Net.Service/Infrastructure/SqlBrokerCatalogReader.cs` does NOT exist (moved to `Persistence/SqlBrokerCatalogReader.cs`).
2. **Acyclic namespace boundaries & zero leakage:**
   - `ServiceInternalNamespacesHaveZeroCircularDependencies` and `ServiceInternalNamespacesRespectLayeredDependencyRules` pass.
   - `Broker/`, `Grpc/`, and `Management/` contain ZERO `Microsoft.Data.SqlClient`, `SqlException`, `SqlConnection`, `SqlTransaction`, `SqlCommand`, or `SqlBrokerTransactionContext.Wrap` references.
   - `END CONVERSATION ... WITH CLEANUP` appears strictly inside `Persistence/SqlDialogMaintenanceStore.cs` (verified by `RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup`).
   - `BrokerEngine.InitializeAsync` calls zero duplicate `ConnectionPoolGuard.Validate(...)` (runs once at startup via `SqlServerTransportOptionsValidator` with logger).
3. **One top-level type per file & LF line endings:**
   - Zero CRLF bytes (`0x0D 0x0A`) across every created or modified `.cs` and `.md` file; every file ends with LF (`0x0A`).
   - Zero compiler/analyzer warnings (`RCS1060`, `IDE0130`, `IDE0161`, `CA1050`, `CA2016`).

---

## Step 2: Full Deterministic `.NET 10` Quality Gate

1. Confirm active SDK version starts with `10.` (`dotnet --version` -> `10.0.401`).
2. Run plain `dotnet restore` (with default `NuGetAudit` enabled; verify zero `NU1903` diagnostics).
3. Run `dotnet format --verify-no-changes --no-restore` -> exit `0`.
4. Run `dotnet build --no-restore` -> `Build succeeded. 0 Warning(s), 0 Error(s)`.
5. Verify `<EnablePackageValidation>true</EnablePackageValidation>` via `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` (delete `obj/pack-check` afterwards).
6. Confirm Docker daemon reachability and run the **complete** test suite (`dotnet test --no-build --verbosity normal`):
   - Unit tests (`ArchitectureGuardTests`, `ServiceTransportAndStoresUnitTests`, `ServiceBoundariesAndSqlDecouplingUnitTests`, `Phase5ConcurrencyAndResiliencyUnitTests`, `Phase6PubSubUnitTests`, `Phase11ManagementAndTestBenchUnitTests`)
   - SQL Server Integration tests (`Phase5`–`Phase12`, `Review3ServiceFixesIntegrationTests`)
   - Performance suite (`Perf01`–`Perf07`)
   - Containerized E2E suite (`E2E01`–`E2E05`)

---

## Step 3: Parallel Independent Read-Only Reviews

Invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`, `Workspace: "inherit"`), providing both with:
- [`README.md`](./README.md), [`wave-1-service-namespace-dag-and-defaults.md`](./wave-1-service-namespace-dag-and-defaults.md), [`wave-2-service-sqlclient-decoupling-and-stores.md`](./wave-2-service-sqlclient-decoupling-and-stores.md), and [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md)
- [`docs/todo4.md`](../../todo4.md)
- [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Static cleanliness output, `git status --short`, and full deterministic gate + test results (`Unit`, SQL Integration, `Perf01`–`Perf07`, `E2E01`–`E2E05`).

Audit Focus:
- **Service Major #1 (Namespace DAG):** Strict layer ordering (`Infrastructure` leaf → `Configuration` → `Topology`/`Transport` → `Persistence` → `Broker` → Edge adapters), `ServiceBrokerServiceDefaults` consolidation + constant forwarding, `ConnectionPoolGuard` SRP + startup log-once behavior, `SqlBrokerCatalogReader` move & escaped LIKE literal, and enforcement by `ArchitectureGuardTests`.
- **Service Major #2 (`SqlClient` & `Wrap` Decoupling):** Consolidated `SqlTransientErrorDetector` helpers & `Exception`/`ISqlErrorCodeProvider` classifiers, complete removal of `Microsoft.Data.SqlClient` and `SqlBrokerTransactionContext.Wrap` from `Broker/`, `Grpc/`, and `Management/`, single-transaction commit/rollback atomicity in `DeadLetterManagementService` & `DialogMaintenanceService`, `WITH CLEANUP` restricted to `SqlDialogMaintenanceStore.cs`, and least-privilege SQL compatibility.

---

## Step 4: Fix Loop (Max 3 Rounds) & Wrap-Up

1. If either reviewer returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding within Batch 2 scope:
   - Dispatch a sequential `dotnet-implementer` (`Workspace: "inherit"`) to resolve all `Blocker`/`Major` findings.
   - Re-run deterministic format, build, pack, and affected/full tests.
   - Re-submit to the reviewer(s) via `send_message` until both return `PASS` (or escalate after 3 rounds).
2. Leave the repository uncommitted (`git commit` is NEVER run by agents), verify zero unintended edits to `AGENTS.md` / `.agents/` and zero leftover `obj/pack-check`, and present a concise summary + a suggested one-line git commit message.
