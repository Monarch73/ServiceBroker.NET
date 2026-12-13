# Wave 4: Deterministic Gate, Static Cleanliness & Independent Reviews

- **Execution Order:** Wave 4 of 4 (runs after Waves 1, 2, and 3 are complete).
- **Subagents:**
  - Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the deterministic gate is green.
- **Prerequisites:** Read [`README.md`](./README.md) and [`wave-1-service-management-split.md`](./wave-1-service-management-split.md) through [`wave-3-client-message-dispatcher.md`](./wave-3-client-message-dispatcher.md).

---

## Step 1: Deterministic `.NET 10` Quality Gate

Run the repository verification script:

```powershell
pwsh C:\work\agent-coding\.agents\skills\dotnet10-orchestrator\scripts\verify-dotnet10.ps1 -Path C:\work\agent-coding\ServiceBroker.NET
```

*(Note: If online `dotnet restore` fails on the pre-existing transitive `NU1903` advisory `GHSA-jhxf-6qff-p2jg` on `Microsoft.Bcl.Cryptography` `10.0.15`, restore with `dotnet restore /p:NuGetAudit=false` and run `--no-restore` format, build, and full `dotnet test`.)*

Confirm:
1. Active `dotnet --version` starts with `10.` (pinned by `global.json`).
2. `dotnet format --verify-no-changes --no-restore` exits `0`.
3. `dotnet build --no-restore` succeeds with **zero warnings** (`TreatWarningsAsErrors`, `RCS1060`, `IDE0130`, `GenerateDocumentationFile`, `EnablePackageValidation`).
4. Full `dotnet test --no-build` suite passes across Unit (including `ServiceManagementSplitUnitTests` and `ClientDispatcherAndBufferUnitTests`), SQL Server Integration, Performance, and Containerized E2E suites.

---

## Step 2: Static Cleanliness Checklist

Before launching reviewers, confirm:
1. `ServiceBrokerManagementService.cs` is deleted and zero references remain anywhere in `src/`.
2. `ClearQueueDisabled` does not appear anywhere in `ServiceBrokerHealthCheck.cs`, `PipelineDiagnosticsService.cs`, or `EndpointReceiveCoordinator.cs`.
3. `WITH CLEANUP` appears exclusively inside `DialogMaintenanceService.cs` (and prose-only `MonitoringWebUiEndpoints.cs`), verified by `ArchitectureGuardTests`.
4. `BufferedResponseSlot.cs` is deleted; zero `EnforceBufferedBatchLimit` or 4-parameter buffer clumps remain in `src/ServiceBroker.Net.Client/Runtime/`.
5. `MessageDispatcher.DispatchAsync` is shallow and concise, delegating to cohesive private helpers and `DeliveryFailureSettlementFactory`.
6. Zero CRLF line endings across all modified/created `.cs` files.

---

## Step 3: Parallel Independent Read-Only Reviews

Once the deterministic gate is green, invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`), providing both with:
- [`docs/plans/item2-management-split-and-client-dispatcher/README.md`](./README.md) and `wave-1`..`wave-3` plan files
- [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Full gate output, static cleanliness results, and `git status --short`

Audit Focus:
- **Service Major #2:** Five-service management split (`PipelineDiagnosticsService`, `TopologyManagementService`, `DeadLetterManagementService`, `SubscriptionManagementService`, `DialogMaintenanceService`) + `ManagementGuard`, eager `EnablePayloadInspection` startup warning (`EventId 1012` logged once on non-Development startup), and read-only purity of `PipelineDiagnosticsService` & `ServiceBrokerHealthCheck`.
- **Client Major #2:** `AtomicOutgoingBuffer` thread-safety, O(1) limit & double-reply precedence, `BufferedSendEndpoint` promotion, `MessageDispatcher.DispatchAsync` helper decomposition, `DeliveryFailureSettlementFactory` (`expectsResponse` trigger, `DelayedRedelivery`, `DeadLetter` reasons, secret scrubbing/truncation), `ConsumeContextAccessor.Current` restoration, and `ClientDispatcherAndBufferUnitTests` quality.

---

## Step 4: Review & Fix Loop (Max 3 Rounds)

If either reviewer returns `CHANGES_REQUESTED`:
1. Consolidate all `Blocker` and `Major` findings and send them to a sequential `dotnet-implementer` (`Workspace: "inherit"`).
2. Re-run the deterministic gate once fixes are applied.
3. Re-submit to every reviewer that returned `CHANGES_REQUESTED` via `send_message` until both return `PASS` (or escalate after 3 rounds).
