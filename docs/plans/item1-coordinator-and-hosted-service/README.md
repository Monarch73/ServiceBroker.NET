# Item #1 Execution Plan: `EndpointReceiveCoordinator` & `ServiceBrokerClientHostedService` Decomposition

- **Source Findings:** [`docs/todo3.md`](../../todo3.md) — Section *"Consolidated Clean Code & Clean Architecture Review"*:
  - **`ServiceBroker.Net.Service` Major #1:** God class & `Grpc/` vs `Broker/` boundary violation in [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs) (1,315 lines; 595-line `RunReceiveWorkerLoopAsync`, direct `Grpc.Core` / `Google.Protobuf` / `ServiceBroker.Net.Protocol.V1` coupling, 4 non-trivial nested types, `RpcException` throw).
  - **`ServiceBroker.Net.Client` Major #1:** 789-line God class in [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs) (mixing `IHostedService` multi-endpoint lifecycle, per-endpoint stream supervision & jittered reconnect backoff, delivery execution & settlement/metrics/credits, and adaptive delivery lease heartbeating, plus 2 nested mutable state classes).
  - **Directly Adjacent In-File Fixes Included Safely in Scope:**
    1. *Service (`GrpcConsumeStreamSession` / `EndpointReceiveCoordinator`):* Gracefully handle `InvalidOperationException`, `RpcException`, and `ObjectDisposedException` when writing `LeaseExtended` replies on a concurrently closing gRPC stream (matching `TrySendDrainingAsync`), preventing `readerTask` fault escalation to `StatusCode.Unknown`.
    2. *Client (`todo3.md` Minor #1):* Close the graceful-shutdown late-delivery race after client stream half-close (`CompleteRequestsAsync`) by gating delivery dispatch on a per-session/stream `requestsClosing` flag set atomically before closing requests.
    3. *Client (`todo3.md` Minor #6 & Client Minor #6):* Widen `[LoggerMessage]` duration parameters on `EventId 2005` (`TotalDelaySeconds`) and `EventId 4004` (`DelayMs`) from `int` to `long`, remove dead `_ = ex;`, merge duplicate `RegisterDelivery`/`UpdateLeaseExpiry` lease-tracking methods into a single monotonic `Math.Max` helper, and parallelize `FinalizeAsync` waits across sessions under a single `FinalCleanupWaitTimeout`.
- **Architecture Spec Reference:** [`docs/spec/03-architecture.md`](../../spec/03-architecture.md) §2.2, §4, §6, §7.2
- **C# 14 / .NET 10 Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Line Endings & Style:** All `.cs` and `.md` files MUST use LF (`\n`, zero CRLF), single file-scoped namespace matching folder (`IDE0130` / `IDE0161`), one top-level type per file (`RCS1060`), and `PascalCase` `const` / `static readonly` fields at the top of each type definition.

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1 through 4 MUST run **sequentially** via `dotnet-implementer` in `Workspace: "inherit"` so each wave builds cleanly on the prior wave's verified compile/test baseline without workspace conflicts.
2. **Wave-Level Gate:** Run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`TreatWarningsAsErrors=true`), and `dotnet test --no-build --filter "TestCategory=Unit"` after every implementation wave.
3. **Final Gate & Parallel Dual Review (Wave 5):** Run static cleanliness checks + full deterministic suite (Unit + SQL Integration + Performance `Perf01`–`Perf07` + Containerized E2E `E2E01`–`E2E05`), followed by parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`).
4. **Known NuGet Audit Workaround:** Pre-existing transitive advisory `NU1903` on `Microsoft.Bcl.Cryptography` `10.0.15` causes plain online `dotnet restore` to fail under `TreatWarningsAsErrors=true`. Always restore using `dotnet restore /p:NuGetAudit=false` (do **not** modify `Directory.Packages.props`), and pass `--no-restore` to format/build commands.
5. **Zero-Trace Agent Hygiene:** Do NOT run `git commit` automatically, and never stage or commit `AGENTS.md`, `GEMINI.md`, or `.agents/`.

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Primary Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-service-consume-session-abstraction.md`](./wave-1-service-consume-session-abstraction.md) | `dotnet-implementer` (sequential) | Introduce `IConsumeDeliverySession` + domain session/settlement models in `Service/Broker/`; extract `CreditWindow`, `PendingDelivery`, `DeliverySettlement`, `SettlementKind`; move all gRPC/Protobuf framing into `Service/Grpc/GrpcConsumeStreamSession.cs`; add architecture guard test. | Format + Build (0 warns) + Unit tests |
| **Wave 2** | [`wave-2-service-settlement-and-receive-worker.md`](./wave-2-service-settlement-and-receive-worker.md) | `dotnet-implementer` (sequential) | Extract `MessageSettlementProcessor`, `EndpointReceiveWorker`, `IReceiveCoordinatorCallbacks`, `ReceiveWorkerContext`, `SettlementOutcome`; slim `EndpointReceiveCoordinator` to cohesive stream/telemetry orchestration; add `EndpointReceiveCoordinatorSplitUnitTests`. | Format + Build (0 warns) + Unit tests |
| **Wave 3** | [`wave-3-client-delivery-coordinator-and-heartbeater.md`](./wave-3-client-delivery-coordinator-and-heartbeater.md) | `dotnet-implementer` (sequential) | Extract `StreamDeliveryTracker`, `DeliveryLeaseHeartbeater`, and `DeliveryExecutionCoordinator` from `ServiceBrokerClientHostedService`; merge duplicate lease-expiry methods; add `ClientHostedServiceSplitUnitTests`. | Format + Build (0 warns) + Unit tests |
| **Wave 4** | [`wave-4-client-consume-stream-worker.md`](./wave-4-client-consume-stream-worker.md) | `dotnet-implementer` (sequential) | Extract `ConsumeStreamWorker` per `docs/spec/03-architecture.md`; slim `ServiceBrokerClientHostedService` to thin multi-endpoint lifecycle (~160–200 lines); close late-delivery shutdown race; widen `2005`/`4004` durations to `long`; parallelize `FinalizeAsync`; verify `EnablePackageValidation`. | Format + Build + Pack + Unit tests |
| **Wave 5** | [`wave-5-verification-and-review.md`](./wave-5-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Static cleanliness assertions, LF verification, full `.NET 10` test suite (Unit + SQL Integration + Perf + E2E), dual read-only review + up to 3 fix rounds. | Full `333+` test suite + Dual `PASS` |

---

## Preserved Public API & Behavioral Invariants

1. **Zero Public NuGet API Breaks:** `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` build with `<EnablePackageValidation>true</EnablePackageValidation>` and `<GenerateDocumentationFile>true</GenerateDocumentationFile>`. Keep all newly extracted Service and Client runtime collaborators `internal` (accessible to tests via `InternalsVisibleTo`).
2. **`EndpointReceiveCoordinator` Compatibility:** Preserve the 13-parameter public constructor, all public diagnostics properties/methods (`ActiveStreamCount`, `ActiveSqlWorkerCount`, `GetReceiveBatchCount`, `LeaseExtensionCount`, `LeaseExpirationCount`, `QuarantinedPoisonCount`, `QueueDisabledDetectionCount`, `IsQueueDisabled`, `GetDisabledEndpoints`, `GetConnectedClients`, `SetPoisonRollbackThreshold`), and `internal long TotalSqlReceiveRoundTrips` so `ServiceBrokerHealthCheck`, `PipelineDiagnosticsService`, and all integration/performance tests remain intact.
3. **`ServiceBrokerClientHostedService` & DI Guardrails:** Preserve the 6-parameter constructor, `IHostedService`-only registration (MUST NOT register `ServiceBrokerClientHostedService` as a concrete singleton), `EndpointStreamStateTracker` / `IEndpointStreamStateProvider` wiring, `StartAsync` non-blocking broker-outage startup, exact startup failure cleanup, and the 4-phase graceful shutdown sequence (`NFR-019` <= 2s idle stop, `FR-018` `ShutdownTimeout` drain).
4. **Logger Categories & `[LoggerMessage]` EventIds:** Preserve existing EventIds (`Service`: `1002`, `1003`, `2003`, `2004`, `4001`, `4002`, `5001`, `5002`; `Client`: `1001`, `1011`, `2005`, `2006`, `3003`, `4001`, `4002`, `4003`, `4004`, `4005`) and logger categories (`ILogger<EndpointReceiveCoordinator>` / `ILogger<ServiceBrokerClientHostedService>` passed into extracted internal workers/coordinators) so existing unit/integration log assertions pass without behavioral drift.
5. **SQL Transaction, Savepoint & `CreditWindow` Safety:**
   - Retain `ensureXactAbortOff: true` on receive worker sessions and invoke `transaction.SavepointAsync("sb_msg_i")` strictly **before** `creditWindow.MarkDelivered()`.
   - Preserve `CreditWindow` `_outstanding` clamp behavior on `GrantFromClient`, `TryReclaimOne`, and `ReturnUnused`. *(Protocol note: Protobuf `GrantCredits` has no `delivery_id`, so tracking naive reclaimed debt without delivery-id correlation would risk permanently starving a credit if a timed-out client never sends `GrantCredits(1)`.)*
   - Unconditionally dispose `heartbeatCts`, `creditGrantCts`, and remove delivery entries in `finally` blocks so `Perf07` (100k soak) retains flat Gen2 heap memory and `Perf01`–`Perf06` stay within budgets.
