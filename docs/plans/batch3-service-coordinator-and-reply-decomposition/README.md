# Batch 3 Execution Plan: Receive Coordinator Cycle Elimination & Reply Manager Decomposition

- **Source Findings:**
  - [`docs/todo4.md`](../../todo4.md) — `ServiceBroker.Net.Service` **Major #3** (`EndpointReceiveCoordinator` manual composition, 14-member `IReceiveCoordinatorCallbacks` cycle, missing read/write interfaces) and **Major #4** (`ReplyEndpointManager` 552-line SRP split & `IDialogPool.ResolveRoutingOptions` ISP violation; note `ConnectionPoolGuard` SRP/startup validation was completed in Batch 2)
  - Tightly coupled items resolved together in scope: **Minor #3** ([`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs) duplicate `AddOptions<T>()` calls & manual broker DI lambdas) and **Minor #6** partial (`IDialogPool` redundant non-optional overloads & `ITopologyModel` parameters on `Broker/` collaborators)
- **Architecture Spec Reference:** [`docs/spec/03-architecture.md`](../../spec/03-architecture.md) §2.1, §3, §4
- **C# 14 / .NET 10 Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Line Endings & Style:** All `.cs` and `.md` files MUST use LF (`\n`, zero CRLF), single file-scoped namespace matching folder (`IDE0130` / `IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const` / `static readonly` fields at the top of each type definition, and full XML documentation on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`).

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1 and 2 MUST run **sequentially** via `dotnet-implementer` in `Workspace: "inherit"` so Wave 2 builds cleanly on Wave 1's verified baseline without workspace conflicts.
2. **Wave-Level Gate:** Run `dotnet --version` (`10.`), `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`TreatWarningsAsErrors=true`), and `dotnet test --no-build --filter "TestCategory=Unit"` after each implementation wave.
3. **Final Gate & Parallel Dual Review (Wave 3):** Run static cleanliness checks + full deterministic suite (plain `dotnet restore` with `NuGetAudit` enabled, format, build, `dotnet pack --no-build` on `Abstractions` & `Client`, full `dotnet test --no-build --verbosity normal` covering Unit, SQL Integration, Performance `Perf01`–`Perf07`, and Containerized E2E `E2E01`–`E2E05`), followed by parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`).
4. **Zero-Trace Agent Hygiene:** Do NOT run `git commit` automatically, and never stage, commit, or add to `.gitignore` any of `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

---

## Target Acyclic Collaboration Graphs

### A. Receive Pipeline (`Major #3`)

```text
ReceivePipelineState (: IReceiveEndpointDiagnostics, IDisposable)   [shared counters & slots]
        ▲                        ▲                     ▲
        │                        │                     │
MessageSettlementProcessor       │             ServiceBrokerHealthCheck /
        ▲                        │             PipelineDiagnosticsService
        │                        │             (depend ONLY on public IReceiveEndpointDiagnostics)
EndpointReceiveWorker ───────────┘
        ▲
        │
EndpointReceiveCoordinator (: IEndpointReceiveCoordinator) ◄── BrokerGrpcService
(zero manual new, zero IDisposable, zero callback interface!)
```

### B. Request / Reply & Routing (`Major #4`)

```text
PendingRequestRegistry (0 deps)                 EndpointRoutingResolver (1 dep)
        ▲                  ▲                              ▲            ▲
        │                  │                              │            │
ReplyReceiveWorker         │                       DialogPoolManager   │
        ▲                  │                       (: IDialogPool)     │
        │                  │                                           │
ReplyEndpointManager ◄─────┴──────── RequestReplyCoordinator ──────────┘
(: IReplyEndpointHost,               (: IRequestCoordinator — zero IDialogPool!)
   IHostedService, IDisposable)
```

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Primary Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-service-coordinator-cycle-and-interfaces.md`](./wave-1-service-coordinator-cycle-and-interfaces.md) | `dotnet-implementer` (sequential) | Service Major #3: create `IReceiveEndpointDiagnostics`, `IEndpointReceiveCoordinator`, and `ReceivePipelineState`; delete [`IReceiveCoordinatorCallbacks.cs`](../../../src/ServiceBroker.Net.Service/Broker/IReceiveCoordinatorCallbacks.cs); register [`MessageSettlementProcessor.cs`](../../../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs) and [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs) directly in DI; shrink [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs) (13 → 7 params); switch `BrokerGrpcService`, `ServiceBrokerHealthCheck`, `PipelineDiagnosticsService`, and test sites to the narrow interfaces; add Wave 1 unit tests in `ServiceCoordinatorAndReplyDecompositionUnitTests.cs`. | Format + Build + Unit tests |
| **Wave 2** | [`wave-2-service-reply-split-dialogpool-and-di.md`](./wave-2-service-reply-split-dialogpool-and-di.md) | `dotnet-implementer` (sequential) | Service Major #4 + Minor #3 + Minor #6 partial: extract `EndpointRoutingResolver`; remove `ResolveRoutingOptions` & collapse redundant overloads on [`IDialogPool.cs`](../../../src/ServiceBroker.Net.Service/Broker/IDialogPool.cs) + widen `ITopologyModel` params in `Broker/`; decompose [`ReplyEndpointManager.cs`](../../../src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs) into `PendingRequestRegistry`, `ReplyReceiveWorker`, `IReplyEndpointHost`, `ReplyEndpointManager`, and `RequestReplyCoordinator`; standardize `DialogPoolManager`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, and [`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs) DI; update test call sites & expand `ServiceCoordinatorAndReplyDecompositionUnitTests.cs`. | Format + Build + Unit tests |
| **Wave 3** | [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Static cleanliness assertions, LF verification, full `.NET 10` test suite (Unit + SQL Integration + `Perf01`–`Perf07` + `E2E01`–`E2E05`), parallel read-only dual review + up to 3 sequential fix rounds. | Full `400+` test suite + Dual `PASS` |

---

## Preserved Concurrency, Lifecycle, Accessibility & DAG Invariants

1. **Accessibility & MS DI Activation Constraints (`CS0051`):**
   - `IReceiveEndpointDiagnostics` and `IReplyEndpointHost` MUST be **`public`** interfaces with complete XML doc comments because [`ServiceBrokerHealthCheck.cs`](../../../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs) and [`PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs) are `public` types and [`IRequestCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/IRequestCoordinator.cs) is consumed via `public` DI services.
   - `IEndpointReceiveCoordinator` MUST remain **`internal`** because `RunStreamSessionAsync(IConsumeDeliverySession, ...)` takes `internal interface IConsumeDeliverySession`.
   - `ReceivePipelineState`, `PendingRequestRegistry`, and `ReplyReceiveWorker` MUST be `internal sealed`; `EndpointReceiveCoordinator` converts from `public sealed partial` to **`internal sealed partial class : IEndpointReceiveCoordinator`** (retaining a `public` constructor for MS DI).
2. **Receive Stream Concurrency, Drain & Slot Pairing:**
   - Per-stream `CreditWindow`, `ConcurrentDictionary<string, PendingDelivery>`, `stopAcceptingCts`, `readerCts`, `abortCts`, `shutdownReg`, `drainingNotifyTask`, and `ReceiveWorkerContext` MUST stay scoped per `RunStreamSessionAsync` invocation — never stored in singleton `ReceivePipelineState`.
   - Preserve exact drain-before-dispose ordering in `RunStreamSessionAsync`'s `finally`, paired `WaitForGlobalWorkerSlotAsync` / `IncrementActiveSqlWorker` / `DecrementActiveSqlWorker` / `ReleaseGlobalWorkerSlot` guards in `EndpointReceiveWorker`, read-only purity (`Only EndpointReceiveWorker may call ClearQueueDisabledState`), and `Interlocked`-guarded idempotent `ReceivePipelineState.Dispose()`.
3. **Request/Reply Concurrency & Shutdown Synchronization:**
   - Serialize cold-start initialization via `ReplyEndpointManager._initGate` with double-checked `_stopping` / `_initialized` checks; `EnsureInitializedAsync` returns the non-null initialized `ReplyServiceUri`.
   - `RequestReplyCoordinator.SendRequestAsync` MUST call `PendingRequestRegistry.Register(...)` **before** `_transport.SendAsync(...)` and `tx.CommitAsync(...)`, removing the handle on failure, timeout, or caller cancellation + calling `SafeEndDialogAutonomouslyAsync`.
   - `ReplyReceiveWorker.ProcessReplyBatchAsync` preserves `HashSet<Guid> endedHandles` same-batch Reply+EndDialog deduping and executes `PendingRequestRegistry.Complete*` inside post-commit `postCommitActions`.
   - `ReplyEndpointManager.StopAsync` sets `_stopping = 1`, waits on `_initGate`, calls `_pendingRequests.CancelAll()` (closing registration so late requests fail fast with `OperationCanceledException` rather than hanging), stops `_workerTask`, and cleans up dynamic reply endpoints.
4. **Architecture Guard & Namespace DAG Compliance (`ArchitectureGuardTests`):**
   - All new types in Waves 1 & 2 live in `src/ServiceBroker.Net.Service/Broker/` under `namespace ServiceBroker.Net.Service.Broker;`, referencing only `ArchitectureGuardTests`-approved layers (`Infrastructure`, `Configuration`, `Topology`, `Transport`, `Persistence`). Zero new `Microsoft.Data.SqlClient` or `WITH CLEANUP` references.
