# Batch 2 Execution Plan: Service Namespace Boundaries & `SqlClient` Decoupling

- **Source Findings:**
  - [`docs/todo4.md`](../../todo4.md) — `ServiceBroker.Net.Service` **Major #1** (circular internal namespace dependencies across `Configuration`, `Topology`, `Infrastructure`, `Broker`, and `Transport`) and **Major #2** (leaky `Microsoft.Data.SqlClient` / `SqlException` / `SqlBrokerTransactionContext.Wrap` coupling across `Broker/`, `Grpc/`, and `Management/`)
  - Tightly coupled items resolved together in scope: **Major #4** partial (`ConnectionPoolGuard` SRP & single startup invocation), **Minor #4** partial (`SqlTransientErrorDetector` 4x duplicated `SqlError` loops), and **Minor #5** partial (duplicate `DefaultPoisonRollbackThreshold`, hardcoded `N'%\_dlq'`, unused `using ServiceBroker.Net.Service.Persistence;` in [`DialogMaintenanceService.cs`](../../../src/ServiceBroker.Net.Service/Management/DialogMaintenanceService.cs))
- **Architecture Spec Reference:** [`docs/spec/03-architecture.md`](../../spec/03-architecture.md) §2.1, §3, §4
- **C# 14 / .NET 10 Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Line Endings & Style:** All `.cs` and `.md` files MUST use LF (`\n`, zero CRLF), single file-scoped namespace matching folder (`IDE0130` / `IDE0161`), one top-level type per file (`RCS1060`), and `PascalCase` `const` / `static readonly` fields at the top of each type definition.

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1 and 2 MUST run **sequentially** via `dotnet-implementer` in `Workspace: "inherit"` so Wave 2 builds cleanly on Wave 1's verified acyclic namespace layout.
2. **Wave-Level Gate:** Run `dotnet --version` (`10.`), `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`TreatWarningsAsErrors=true`), and `dotnet test --no-build --filter "TestCategory=Unit"` after each implementation wave.
3. **Final Gate & Parallel Dual Review (Wave 3):** Run static cleanliness checks + full deterministic suite (plain `dotnet restore` with `NuGetAudit` enabled, format, build, `dotnet pack --no-build` on `Abstractions` & `Client`, full `dotnet test --no-build --verbosity normal` covering Unit, SQL Integration, Performance `Perf01`–`Perf07`, and Containerized E2E `E2E01`–`E2E05`), followed by parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`).
4. **Zero-Trace Agent Hygiene:** Do NOT run `git commit` automatically, and never stage, commit, or add to `.gitignore` any of `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

---

## Target Strictly Acyclic Namespace DAG

```text
Layer 0 (Leaf — 0 internal dependencies):
  Infrastructure   ──► (ISqlConnectionFactory, SqlConnectionFactory, SqlErrorNumbers,
                        SqlIdentifierValidator, SqlTransientErrorDetector,
                        ISqlErrorCodeProvider, ServiceBrokerLogEventIds, ConnectionPoolGuard)

Layer 1 (Allowed: Infrastructure):
  Configuration    ──► Infrastructure
                       (ServiceBrokerServiceDefaults, Options, OptionsValidators)

Layer 2 (Allowed: Infrastructure, Configuration — siblings independent):
  Topology         ──► Infrastructure, Configuration
  Transport        ──► Infrastructure, Configuration

Layer 3 (Allowed: Infrastructure, Configuration, Topology, Transport):
  Persistence      ──► Infrastructure, Topology, Transport
                       (+ moved SqlBrokerCatalogReader + new DLQ/Maintenance/Catalog stores)

Layer 4 (Allowed: Infrastructure, Configuration, Topology, Transport, Persistence):
  Broker           ──► Infrastructure, Configuration, Topology, Transport, Persistence

Layer 5 (Edge Adapters — Allowed: Layers 0–4, ZERO sibling-to-sibling dependencies):
  Grpc             ──► Broker, Configuration, Infrastructure
  Health           ──► Broker, Configuration, Infrastructure, Persistence, Topology
  Management       ──► Broker, Configuration, Infrastructure, Persistence, Topology, Transport
  WebUi            ──► Configuration

Layer 6 (Composition Root):
  ServiceBroker.Net.Service (ServiceBrokerServiceExtensions) & Program.cs ──► All
```

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Primary Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-service-namespace-dag-and-defaults.md`](./wave-1-service-namespace-dag-and-defaults.md) | `dotnet-implementer` (sequential) | Service Major #1 + `ConnectionPoolGuard` SRP + Minor #5 constants/literal: break all 6 cycle edges across `Configuration`, `Topology`, `Infrastructure`, `Broker`, and `Transport`; centralize defaults in [`ServiceBrokerServiceDefaults.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs); move `SqlBrokerCatalogReader` → `Persistence/`; narrow `ConnectionPoolGuard`; update Phase 5/6 unit tests; add permanent namespace DAG guards in [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs). | Format + Build + Unit tests |
| **Wave 2** | [`wave-2-service-sqlclient-decoupling-and-stores.md`](./wave-2-service-sqlclient-decoupling-and-stores.md) | `dotnet-implementer` (sequential) | Service Major #2 + Minor #4 & #5: consolidate `SqlTransientErrorDetector` loops & add `Exception` + `ISqlErrorCodeProvider` overloads; remove `Microsoft.Data.SqlClient` / `SqlException` from all 8 `Broker/` files, `Grpc/BrokerGrpcService.cs`, `ManagementApiEndpoints.cs`, `DeadLetterManagementService.cs`, `DialogMaintenanceService.cs`, and `PipelineDiagnosticsService.cs`; extract `IDeadLetterQueueStore`, `IDialogMaintenanceStore`, `IBrokerCatalogStore`; update tests & add `BrokerGrpcAndManagement_ContainZeroSqlClientReferences`. | Format + Build + Unit tests |
| **Wave 3** | [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Static cleanliness checks, LF verification, full `.NET 10` test suite (Unit + SQL Integration + `Perf01`–`Perf07` + `E2E01`–`E2E05`), parallel read-only dual review + up to 3 sequential fix rounds. | Full `390+` test suite + Dual `PASS` |

---

## Preserved API, Transaction Atomicity & Security Invariants

1. **Public Constant Compatibility:** Forward [`TopologyModel.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyModel.cs) (`DefaultSchemaName`, `DefaultServicePrefix`, `DefaultBrokerServiceName`), [`SqlServiceBrokerTransport.cs`](../../../src/ServiceBroker.Net.Service/Transport/SqlServiceBrokerTransport.cs) (`MaxReceiveBatchSize`), and [`PoisonMessageGuard.cs`](../../../src/ServiceBroker.Net.Service/Broker/PoisonMessageGuard.cs) (`MinRollbackThreshold`, `DefaultRollbackThreshold`, `MaxRollbackThreshold`) to `ServiceBrokerServiceDefaults` so existing callers and unit test assertions remain source- and binary-compatible.
2. **Single-Transaction Atomicity in Management Operations:**
   - [`DeadLetterManagementService.cs`](../../../src/ServiceBroker.Net.Service/Management/DeadLetterManagementService.cs) (`ReplayDeadLettersAsync`, `PurgeDeadLettersAsync`) MUST open ONE `IBrokerTransactionContext` via `IBrokerTransactionFactory.BeginTransactionAsync`, share it across `_transport.ReceiveBatchAsync`, `_systemHandler.TryHandleAsync`, `_dispatcher.SendOnTransactionAsync`, and `_deadLetterRouter.RequeueRawDeadLetterAsync`, call `SafeRollbackAsync()` on failure, and `CommitAsync` only after all operations succeed.
   - [`DialogMaintenanceService.cs`](../../../src/ServiceBroker.Net.Service/Management/DialogMaintenanceService.cs) MUST open ONE `IBrokerTransactionContext` via `IBrokerTransactionFactory.BeginTransactionAsync`, pass it into `_maintenanceStore.CleanupStaleDialogsAsync(...)` and `_dialogPool.InvalidateHandleAsync(...)`, and commit atomically.
3. **`WITH CLEANUP` Administrative Security Guardrail (`ArchitectureGuardTests.cs`):**
   - Moving `END CONVERSATION @handle WITH CLEANUP;` into `Persistence/SqlDialogMaintenanceStore.cs` MUST update [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs#L103-L152) to allowlist ONLY `SqlDialogMaintenanceStore.cs` instead of `DialogMaintenanceService.cs`, preserving the guarantee that zero runtime messaging paths execute `WITH CLEANUP`.
4. **Least-Privilege SQL Compatibility (`Review3ServiceFixesIntegrationTests`):**
   - `SqlDeadLetterQueueStore.PeekAsync` runs `SELECT TOP (@maxCount)` via `IBrokerTransactionFactory.ExecuteAutonomousAsync` (zero elevated DDL permissions required).
   - Keep `SqlBrokerTransactionContext.Wrap(...)` `internal static` so all 18 existing integration test call sites continue compiling unchanged.
