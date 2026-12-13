# Item #2 Remediation Plan: Service Management Split & Client Dispatcher/Buffer Decomposition

> **Scope:** Remediate **Item #2** in [`docs/todo3.md`](../../todo3.md) (*Consolidated Clean Code & Clean Architecture Review*):
> - **Service Major #2:** Decompose the 873-line, 16-parameter `ServiceBrokerManagementService` God service into focused feature services; move the lazy constructor `EnablePayloadInspection` warning (`EventId 1012`) to eager startup validation; and remove hidden `ClearQueueDisabled` state mutations from read-only `GetOverviewAsync` and `ServiceBrokerHealthCheck`.
> - **Client Major #2:** Encapsulate the 4-parameter outgoing buffer clump (`bufferedSends`, `bufferedPublishes`, `responseSlot`, `bufferLock`) and O(1) limit enforcement inside `AtomicOutgoingBuffer` (promoting `BufferedSendEndpoint` and deleting `BufferedResponseSlot`), and decompose 282-line `MessageDispatcher.DispatchAsync` into cohesive helpers plus `DeliveryFailureSettlementFactory` (while restoring `ConsumeContextAccessor.Current` in `try`/`finally`).

---

## Architectural & Execution Decisions

1. **Sequential `dotnet-implementer` Execution (`Workspace: "inherit"`):**
   - Execute all implementation waves **sequentially** (**Wave 1 → Wave 2 → Wave 3 → Wave 4**) so subagents never collide on shared files or tests.
2. **Service Major #2 — Five Focused Management Services + `ManagementGuard` (Delete `ServiceBrokerManagementService`):**
   - `ServiceBrokerManagementService` is not part of [`docs/spec/`](../../spec/README.md) public API contracts (`0` references outside `Service` and `Tests`). Delete it completely and route [`ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs) directly to 5 focused singletons:
     - `PipelineDiagnosticsService` (strictly read-only DMV/catalog overview)
     - `TopologyManagementService` (T-SQL script export + live `ValidateOnly` audit)
     - `DeadLetterManagementService` (DLQ peek/replay/purge + `MapDeadLetterToSummaryDto` & header/payload redaction)
     - `SubscriptionManagementService` (list/delete durable subscriptions)
     - `DialogMaintenanceService` (gated administrative `END CONVERSATION WITH CLEANUP` — sole `WITH CLEANUP` owner)
     - `ManagementGuard` (`internal static class` centralizing `EnsureWriteAllowed`)
   - Update [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs) (`L105, 130, 150`) to allowlist `DialogMaintenanceService.cs` instead of `ServiceBrokerManagementService.cs`.
   - Emit `EnablePayloadInspection` warning (`EventId 1012`) eagerly in [`ManagementOptionsValidator.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ManagementOptionsValidator.cs) using optional `(IHostEnvironment? hostEnvironment = null, ILogger<ManagementOptionsValidator>? logger = null)` plus an `Interlocked.Exchange` once-guard so it logs strictly once during `.ValidateOnStart()` across both `ServiceBrokerServiceExtensions.cs` and `Program.cs`.
   - Remove `_receiveCoordinator.ClearQueueDisabled(...)` from both `ServiceBrokerHealthCheck` and `PipelineDiagnosticsService`, **and** delete `EndpointReceiveCoordinator.ClearQueueDisabled` (self-healing at `EndpointReceiveCoordinator.cs:476` + live `sys.service_queues` precedence preserves 100% of SQL `9617` recovery invariants).
3. **Client Major #2 — `AtomicOutgoingBuffer` + `DeliveryFailureSettlementFactory` + `MessageDispatcher` Decomposition:**
   - All touched Client types are `internal` — **zero public API changes** (`<EnablePackageValidation>true</EnablePackageValidation>` stays green).
   - Fold `BufferedResponseSlot` into `AtomicOutgoingBuffer` (O(1) byte tracking, lazy list allocation, double-reply checked before size limit, immutable ACK snapshot arrays).
   - Promote `BufferedSendEndpoint` to its own top-level file (`RCS1060`).
   - Decompose `MessageDispatcher.DispatchAsync` into cohesive private helpers + pure `DeliveryFailureSettlementFactory` (preserving `delivery.ExpectsResponse` trigger!), introduce `private readonly record struct AttemptDispatchContext`, restore `ConsumeContextAccessor.Current` in `try`/`finally`, and widen `LogImmediateRetryScheduled` `delayMs` from `int` to `long`.

---

## Sequential Wave Roadmap

| Order | Wave | Target Scope | Plan Document | Execution Mode |
|---|---|---|---|---|
| 1 | Wave 1 | `ServiceBroker.Net.Service` 5-service management split, eager `EnablePayloadInspection` startup warning, `ClearQueueDisabled` removal & tests | [`wave-1-service-management-split.md`](./wave-1-service-management-split.md) | Sequential (`Workspace: "inherit"`) |
| 2 | Wave 2 | `ServiceBroker.Net.Client` `AtomicOutgoingBuffer`, `BufferedSendEndpoint` promotion, `BufferedResponseSlot` deletion & buffer tests | [`wave-2-client-atomic-buffer.md`](./wave-2-client-atomic-buffer.md) | Sequential (`Workspace: "inherit"`) |
| 3 | Wave 3 | `ServiceBroker.Net.Client` `MessageDispatcher.DispatchAsync` decomposition, `DeliveryFailureSettlementFactory`, `ConsumeContextAccessor` restore & tests | [`wave-3-client-message-dispatcher.md`](./wave-3-client-message-dispatcher.md) | Sequential (`Workspace: "inherit"`) |
| 4 | Wave 4 | Full deterministic `.NET 10` gate (`verify-dotnet10.ps1`), static cleanliness checks & parallel independent dual reviews | [`wave-4-verification-and-review.md`](./wave-4-verification-and-review.md) | Gate + Read-only parallel reviewers |

---

## Global Non-Negotiable Guardrails

Every subagent (`dotnet-implementer`, `dotnet-qa`, `dotnet-reviewer`, `dotnet-clean-reviewer`) MUST enforce these invariants:

1. **Toolchain, Layout & Naming:**
   - Confirm `dotnet --version` starts with `10.` (pinned via [`global.json`](../../../global.json)).
   - Respect [`Directory.Build.props`](../../../Directory.Build.props) and [`.editorconfig`](../../../.editorconfig): `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, `RCS1060` (one top-level type per file), `IDE0130`/`IDE0161`, LF line endings (`end_of_line = lf`), top-of-type `PascalCase` `const`/`static readonly` fields, and complete XML docs on all `public` types/members (`GenerateDocumentationFile=true`).
   - `<EnablePackageValidation>true</EnablePackageValidation>` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client`: zero breaking public API changes.
2. **Behavioral & Test Guards:**
   - [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs): `WITH CLEANUP` exclusively in `DialogMaintenanceService.cs` (updated from `ServiceBrokerManagementService.cs`).
   - Least-privilege `9617` retention (`Review3ServiceFixesIntegrationTests.cs:622-800`) and active-stream `9617` recovery (`Phase9ReliabilityIntegrationTests.cs:262-314`, `Phase10ObservabilityIntegrationTests.cs:241-356`, `Phase11ContainerizedE2ETests.cs:387-428`).
   - `DeliveryFailureSettlementFactory`: `RequestFault` triggered strictly by `delivery.ExpectsResponse` (`Phase7RequestResponseUnitTests.cs:169-222`), NOT `envelope.ResponseService`.
   - `MessageDispatcher` constructor and `DispatchAsync(ClientEndpointRegistration, ReceivedClientDelivery, CancellationToken)` signature remain unchanged.
   - Keep `DeadLetterManagementService.ReplayDeadLettersAsync` scan-budget logic (`docs/todo3.md` Minor #8) and `ManagementApiEndpoints` `IEndpointFilter` (`docs/todo3.md` Service Minor #3) out of scope for Item #2.

---

## Key Reference Documents

- Findings baseline: [`docs/todo3.md`](../../todo3.md)
- Solution architecture spec: [`docs/spec/03-architecture.md`](../../spec/03-architecture.md)
- C# 14 / .NET 10 coding standards: [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Deterministic quality gate script: [`.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1`](../../../../.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1)
