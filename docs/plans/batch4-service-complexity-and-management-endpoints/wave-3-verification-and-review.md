# Wave 3: Static Cleanliness, Full Deterministic Gate & Independent Dual Review

- **Execution Order:** Wave 3 of 3 (runs after Waves 1 & 2 are complete).
- **Subagents:** Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the full deterministic gate passes.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-management-api-filter-and-diagnostics.md`](./wave-1-management-api-filter-and-diagnostics.md), and [`wave-2-broker-and-topology-decomposition.md`](./wave-2-broker-and-topology-decomposition.md).

---

## Step 1: Static Cleanliness Verification Checklist

Run targeted checks across `src/` (excluding `bin/` and `obj/`):
1. **Management API & ProblemDetails (`Major #5` + `Minor #6`):**
   - `ManagementEndpointErrorMetadata.cs` and `ManagementApiExceptionFilter.cs` exist in `src/ServiceBroker.Net.Service/Management/` (`RCS1060`, one top-level type per file).
   - `ManagementApiEndpoints.cs` attaches `ManagementApiExceptionFilter` on the `/api/v1` group, contains zero `new { error =` error payloads, zero inline `try/catch` blocks, and zero `MapSqlError`.
   - `MonitoringWebUiEndpoints.cs` defines `formatApiError` reading `d.detail || d.error || d.title` and has zero leftover `d.error ||` expressions across the 7 management handlers.
2. **Complexity & Constant Hoisting (`Major #5`):**
   - `PendingDelivery.cs` uses `TryGetRemainingLeaseOrExpire` with exactly 2 `lock (_leaseLock)` blocks total (`TryExtendLease` + `TryGetRemainingLeaseOrExpire`).
   - `EndpointReceiveWorker.cs` cleanly delegates `RunAsync`, `ProcessBatchAsync`, and `ProcessApplicationMessageAsync` steps with zero broken slot/credit/savepoint ordering.
   - `TopologyProvisioner.cs` hoists all 6 catalog-check SQL queries (`TableExistsSql` shared) and SQL parameter-length constants in `PascalCase` at the top of the class.
3. **Acyclic DAG & `SqlClient` Boundary Preservation:**
   - `ArchitectureGuardTests` (`ServiceInternalNamespacesHaveZeroCircularDependencies`, `ServiceInternalNamespacesRespectLayeredDependencyRules`, `RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup`) and `BrokerGrpcAndManagement_ContainZeroSqlClientReferences` pass cleanly.
4. **LF Line Endings & Analyzer Hygiene:**
   - Zero CRLF bytes (`0x0D 0x0A`) across every created or modified `.cs` and `.md` file; every file ends with LF (`0x0A`).
   - Zero compiler/analyzer warnings (`RCS1060`, `IDE0130`, `IDE0161`, `CS1591`, `CA1050`, `CA2016`).

---

## Step 2: Full Deterministic `.NET 10` Quality Gate

Run commands **sequentially** (never run `build` and `test` concurrently so `testhost` cannot lock DLLs):
1. Confirm active SDK version starts with `10.` (`dotnet --version` → `10.0.401`).
2. Run plain `dotnet restore` (with default `NuGetAudit` enabled; verify zero `NU1903` diagnostics).
3. Run `dotnet format --verify-no-changes --no-restore` → exit `0`.
4. Run `dotnet build --no-restore` → `Build succeeded. 0 Warning(s), 0 Error(s)`.
5. Verify `<EnablePackageValidation>true</EnablePackageValidation>` via `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` into `obj/pack-check`, then delete `obj/pack-check`.
6. Run the **complete** test suite (`dotnet test --no-build --verbosity normal`):
   - Unit tests (including `ServiceComplexityAndManagementApiUnitTests`, `ServiceManagementSplitUnitTests`, `EndpointReceiveCoordinatorSplitUnitTests`, `ArchitectureGuardTests`)
   - SQL Server Integration tests (including `Phase11ManagementIntegrationTests`, `TopologyProvisionerIntegrationTests`, `Review3ServiceFixesIntegrationTests`, and `Phase5`–`Phase12`)
   - Performance suite (`Perf01`–`Perf07`)
   - Containerized E2E suite (`E2E01`–`E2E05`)

---

## Step 3: Parallel Independent Read-Only Reviews

Invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`, `Workspace: "inherit"`), providing both with:
- [`README.md`](./README.md), [`wave-1-management-api-filter-and-diagnostics.md`](./wave-1-management-api-filter-and-diagnostics.md), [`wave-2-broker-and-topology-decomposition.md`](./wave-2-broker-and-topology-decomposition.md), and [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md)
- [`docs/todo4.md`](../../todo4.md)
- [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Static cleanliness output, `git status --short`, and full deterministic gate + test results (`Unit`, SQL Integration, `Perf01`–`Perf07`, `E2E01`–`E2E05`).

Audit Focus:
- **Management API (`Major #5` + `Minor #6`):** `ManagementApiExceptionFilter` exception mapping accuracy, secret scrubbing on every error path, `OperationCanceledException` / `OutOfMemoryException` handling, RFC 7807 `ProblemDetails` OpenAPI metadata, `DELETE /api/v1/subscriptions` `404 { deleted = false }` preservation, and `MonitoringWebUiEndpoints` `formatApiError` compatibility.
- **Complexity Decomposition (`Major #5`):** `PipelineDiagnosticsService`, `PendingDelivery` lock atomicity & race safety (`TryGetRemainingLeaseOrExpire`), `EndpointReceiveWorker` slot/credit/savepoint/poison-guard invariants, and `TopologyProvisioner` SQL constant hoisting, missing-object formatting, and transaction rollback safety.

---

## Step 4: Fix Loop (Max 3 Rounds) & Wrap-Up

1. If either reviewer returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding within Batch 4 scope:
   - Dispatch a sequential `dotnet-implementer` (`Workspace: "inherit"`) to resolve all `Blocker`/`Major` findings.
   - Re-run deterministic format, build, pack, and affected/full tests.
   - Re-submit to the reviewer(s) via `send_message` until both return `PASS` (or escalate after 3 rounds).
2. Leave the repository uncommitted (`git commit` is NEVER run by agents), verify zero unintended edits to `AGENTS.md` / `.agents/` and zero leftover `obj/pack-check`, and present a concise summary + a suggested one-line git commit message.
