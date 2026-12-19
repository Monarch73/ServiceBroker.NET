# Batch 4 Execution Plan: Service Complexity Decomposition & Management API ProblemDetails Unification

- **Source Findings:**
  - [`docs/todo4.md`](../../todo4.md) — `ServiceBroker.Net.Service` **Major #5** (long methods, deep nesting, and repeated boilerplate across [`ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs), [`PendingDelivery.cs`](../../../src/ServiceBroker.Net.Service/Broker/PendingDelivery.cs), [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs), [`PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs), and [`TopologyProvisioner.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs))
  - [`docs/todo4.md`](../../todo4.md) — `ServiceBroker.Net.Service` **Minor #6** remaining item (unify RFC 7807 `ProblemDetails` vs ad-hoc `{ error = ... }` error responses in [`ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs), plus aligning [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) JS error parsing to read `detail`)
- **Milestone:** Completing Batch 4 resolves **100% of Major findings** across both `ServiceBroker.Net.Client` and `ServiceBroker.Net.Service`.
- **Spec References:** [`01-functional-requirements.md`](../../spec/01-functional-requirements.md) (`FR-048`, `FR-049`), [`03-architecture.md`](../../spec/03-architecture.md), [`06-public-api.md`](../../spec/06-public-api.md), [`ADR-012.md`](../../spec/adr/ADR-012.md)
- **C# 14 / .NET 10 Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Line Endings & Style:** All `.cs` and `.md` files MUST use LF (`\n`, zero CRLF), trailing LF, single file-scoped namespace matching folder (`IDE0130` / `IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const` / `static readonly` fields at the top of each type definition, and full XML documentation on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`).

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1 and 2 MUST run **sequentially** via `dotnet-implementer` in `Workspace: "inherit"` so Wave 2 builds cleanly on Wave 1's verified baseline without workspace conflicts.
2. **Wave-Level Gate:** Run `dotnet --version` (must start with `10.`), `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`TreatWarningsAsErrors=true`), and `dotnet test --no-build --filter "TestCategory=Unit"` sequentially after each implementation wave.
3. **Final Gate & Parallel Dual Review (Wave 3):** Run static cleanliness checks + full deterministic suite (plain `dotnet restore` with `NuGetAudit` enabled, format, build, `dotnet pack --no-build` on `Abstractions` & `Client`, full `dotnet test --no-build --verbosity normal` covering Unit, SQL Server Integration, `Perf01`–`Perf07`, and Containerized `E2E01`–`E2E05`), followed by parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`).
4. **Zero-Trace Agent Hygiene:** Do NOT run `git commit` automatically, and never stage, commit, or add to `.gitignore` any of `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Primary Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-management-api-filter-and-diagnostics.md`](./wave-1-management-api-filter-and-diagnostics.md) | `dotnet-implementer` (sequential) | Extract `ManagementEndpointErrorMetadata` & `ManagementApiExceptionFilter` (`IEndpointFilter` on `/api/v1`), unify exception error responses to RFC 7807 `ProblemDetails`, decompose [`ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs), align [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) JS error parsing (`formatApiError`), decompose [`PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs) `GetOverviewAsync`, and create Wave 1 tests in `ServiceComplexityAndManagementApiUnitTests.cs`. | Format + Build + Unit tests |
| **Wave 2** | [`wave-2-broker-and-topology-decomposition.md`](./wave-2-broker-and-topology-decomposition.md) | `dotnet-implementer` (sequential) | Extract `TryGetRemainingLeaseOrExpire` in [`PendingDelivery.cs`](../../../src/ServiceBroker.Net.Service/Broker/PendingDelivery.cs), decompose `RunAsync` / `ProcessBatchAsync` / `ProcessApplicationMessageAsync` in [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs), hoist SQL & length constants and decompose `ValidateOnlyAsync` / `AutoCreateAsync` in [`TopologyProvisioner.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs), and expand `ServiceComplexityAndManagementApiUnitTests.cs`. | Format + Build + Unit tests |
| **Wave 3** | [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Static cleanliness assertions, LF verification, full `.NET 10` test suite (Unit + SQL Integration + `Perf01`–`Perf07` + `E2E01`–`E2E05`), parallel read-only dual review + up to 3 sequential fix rounds. | Full `405+` test suite + Dual `PASS` |

---

## Preserved Behavioral, Concurrency, HTTP Contract & DAG Invariants

1. **HTTP & OpenAPI Contract:**
   - All exception-mapped error responses on `/api/v1` return RFC 7807 `ProblemDetails` (`application/problem+json`) with secret-scrubbed `detail` via `SensitiveDataRedactor.ScrubSecrets`.
   - Preserve exact HTTP status codes (`400` on validation/configuration errors, `403` on forbidden management actions, `404` on SQL invalid object error `208`, `503` on SQL / overview non-fatal errors) and preserve non-exception domain responses (`200 { deleted = true }` / `404 { deleted = false }` on `DELETE /api/v1/subscriptions`).
   - Update [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) JS error parsing to prefer `d.detail || d.error || d.title` so browser notices display `ProblemDetails.detail` seamlessly.
2. **Zero Public Signature Breaking Changes:**
   - `ManagementApiEndpoints.MapServiceBrokerManagementApi`, `PipelineDiagnosticsService`, and `TopologyProvisioner` retain their exact public signatures and DTO schemas.
   - New management filter/metadata types live in `src/ServiceBroker.Net.Service/Management/` under `namespace ServiceBroker.Net.Service.Management;` as `internal sealed` types (`RCS1060`, one top-level type per file).
3. **`PendingDelivery` Concurrency Invariants:**
   - Atomic `_leaseLock` check inside `TryGetRemainingLeaseOrExpire` preserves concurrent `TryExtendLease` up to `maxLeaseExpiry`, immediate expiry without calling `WaitAsync`, winning ACK/NACK on timeout races, and `OperationCanceledException` mapping to `SettlementKind.Abandoned`.
4. **`EndpointReceiveWorker` Reliability Invariants:**
   - Preserve exact global worker slot acquisition/release pairing, session disposal/recreation, `CreditWindow` unused-credit return and `TryReclaimOne()` on send failure, per-message `sb_msg_i` savepoint before `MarkDelivered`, `endedHandles` same-batch deduplication, `deliverySent` poison-guard failure attribution, and slow-consumer warning logging.
5. **`TopologyProvisioner` Catalog & Transaction Invariants:**
   - Preserve exact missing-object formatting (`SCHEMA:[...]`, `MESSAGE TYPE:[...]`, `CONTRACT:[...]`, `TABLE:[...].[...]`, `QUEUE:[...].[...]`, `SERVICE:[...]`, `SCHEMA VERSION:...`), exact validation order, `sp_getapplock` + `ReadCommitted` transaction rollback safety, and `BrokerGuidChanged` purge of `DialogPool` and `DelayedRetryState`.
6. **Architecture Guard & Namespace DAG Compliance (`ArchitectureGuardTests`):**
   - Zero new `Microsoft.Data.SqlClient` or `WITH CLEANUP` references in `Broker/` or `Management/`.
   - Layered namespace DAG stays strictly acyclic; all `const` / `static readonly` fields remain `PascalCase` at the top of each type.
