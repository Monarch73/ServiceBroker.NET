# Wave 3: Static Cleanliness, Full Deterministic Gate & Independent Dual Review

- **Execution Order:** Wave 3 of 3 (runs after Waves 1 & 2 are complete).
- **Subagents:** Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the full deterministic gate passes.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-service-coordinator-cycle-and-interfaces.md`](./wave-1-service-coordinator-cycle-and-interfaces.md), and [`wave-2-service-reply-split-dialogpool-and-di.md`](./wave-2-service-reply-split-dialogpool-and-di.md).

---

## Step 1: Static Cleanliness Verification Checklist

Run targeted checks across `src/` (excluding `bin/` and `obj/`):
1. **Deleted legacy abstractions & manual composition:**
   - `src/ServiceBroker.Net.Service/Broker/IReceiveCoordinatorCallbacks.cs` does NOT exist.
   - `EndpointReceiveCoordinator.cs` has `<= 7` constructor parameters, zero `IDisposable`, and zero `new MessageSettlementProcessor` / `new EndpointReceiveWorker`.
   - `IDialogPool.cs` does NOT declare `ResolveRoutingOptions`, and `RequestReplyCoordinator.cs` has zero references to `IDialogPool`.
   - `ServiceBrokerServiceExtensions.cs` has zero duplicate `AddOptions<T>()` calls and zero manual broker lambdas for `DialogPoolManager`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, `DeadLetterRouter`, or `DelayedRetryScheduler`.
2. **Acyclic DAG & `SqlClient` boundary preservation:**
   - `ArchitectureGuardTests` (`ServiceInternalNamespacesHaveZeroCircularDependencies`, `ServiceInternalNamespacesRespectLayeredDependencyRules`, `RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup`) and `BrokerGrpcAndManagement_ContainZeroSqlClientReferences` pass cleanly.
3. **One top-level type per file & LF line endings:**
   - Zero CRLF bytes (`0x0D 0x0A`) across every created or modified `.cs` and `.md` file; every file ends with LF (`0x0A`).
   - Zero compiler/analyzer warnings (`RCS1060`, `IDE0130`, `IDE0161`, `CS1591`, `CA1050`, `CA2016`).

---

## Step 2: Full Deterministic `.NET 10` Quality Gate

1. Confirm active SDK version starts with `10.` (`dotnet --version` -> `10.0.401`).
2. Run plain `dotnet restore` (with default `NuGetAudit` enabled; verify zero `NU1903` diagnostics).
3. Run `dotnet format --verify-no-changes --no-restore` -> exit `0`.
4. Run `dotnet build --no-restore` -> `Build succeeded. 0 Warning(s), 0 Error(s)`.
5. Verify `<EnablePackageValidation>true</EnablePackageValidation>` via `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` (delete `obj/pack-check` afterwards).
6. Run the **complete** test suite (`dotnet test --no-build --verbosity normal`):
   - Unit tests (`ServiceCoordinatorAndReplyDecompositionUnitTests`, `EndpointReceiveCoordinatorSplitUnitTests`, `ServiceManagementSplitUnitTests`, `ArchitectureGuardTests`, `ServiceTransportAndStoresUnitTests`, `Phase10ObservabilityUnitTests`, `Phase11ManagementAndTestBenchUnitTests`, `Phase12ProductionReadinessUnitTests`)
   - SQL Server Integration tests (`Phase5`–`Phase12`, especially `Phase7RequestResponseIntegrationTests`, `Phase8TransactionsAndLeaseIntegrationTests`, `Phase9ReliabilityIntegrationTests`, `Review3ServiceFixesIntegrationTests`)
   - Performance suite (`Perf01`–`Perf07`)
   - Containerized E2E suite (`E2E01`–`E2E05`)

---

## Step 3: Parallel Independent Read-Only Reviews

Invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`, `Workspace: "inherit"`), providing both with:
- [`README.md`](./README.md), [`wave-1-service-coordinator-cycle-and-interfaces.md`](./wave-1-service-coordinator-cycle-and-interfaces.md), [`wave-2-service-reply-split-dialogpool-and-di.md`](./wave-2-service-reply-split-dialogpool-and-di.md), and [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md)
- [`docs/todo4.md`](../../todo4.md)
- [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Static cleanliness output, `git status --short`, and full deterministic gate + test results (`Unit`, SQL Integration, `Perf01`–`Perf07`, `E2E01`–`E2E05`).

Audit Focus:
- **Service Major #3 (`EndpointReceiveCoordinator` & Narrow Interfaces):** Elimination of 14-member callback cycle, direct DI registration of `MessageSettlementProcessor` and `EndpointReceiveWorker`, public `IReceiveEndpointDiagnostics` vs internal `IEndpointReceiveCoordinator`, idempotent `ReceivePipelineState.Dispose()`, per-stream drain/slot/cancellation invariants.
- **Service Major #4 + Minor #3 & #6 (`ReplyEndpointManager`, `IDialogPool`, DI):** Clean 4-part decomposition (`PendingRequestRegistry`, `ReplyReceiveWorker`, `IReplyEndpointHost`/`ReplyEndpointManager`, `RequestReplyCoordinator`), `EndpointRoutingResolver` removing `IDialogPool` ISP violation, `PendingRequestRegistry` shutdown/race safety, collapsed `IDialogPool` overloads & `ITopologyModel` params, and `ServiceBrokerServiceExtensions` clean `AddOptions` + `AddSingleton<T>()` registrations.

---

## Step 4: Fix Loop (Max 3 Rounds) & Wrap-Up

1. If either reviewer returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding within Batch 3 scope:
   - Dispatch a sequential `dotnet-implementer` (`Workspace: "inherit"`) to resolve all `Blocker`/`Major` findings.
   - Re-run deterministic format, build, pack, and affected/full tests.
   - Re-submit to the reviewer(s) via `send_message` until both return `PASS` (or escalate after 3 rounds).
2. Leave the repository uncommitted (`git commit` is NEVER run by agents), verify zero unintended edits to `AGENTS.md` / `.agents/` and zero leftover `obj/pack-check`, and present a concise summary + a suggested one-line git commit message.
