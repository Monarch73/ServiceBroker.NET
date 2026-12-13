# Wave 4: Deterministic Gate, Static Cleanliness & Independent Reviews

- **Execution Order:** Wave 4 of 4 (runs after Waves 1, 2, and 3 are complete).
- **Subagents:**
  - Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the deterministic gate is green.
- **Prerequisites:** Read [`README.md`](./README.md) and [`wave-1-service-core-abstractions.md`](./wave-1-service-core-abstractions.md) through [`wave-3-client-health-state-provider.md`](./wave-3-client-health-state-provider.md).

---

## Step 1: Deterministic `.NET 10` Quality Gate

Run the repository verification script:

```powershell
pwsh C:\work\agent-coding\.agents\skills\dotnet10-orchestrator\scripts\verify-dotnet10.ps1 -Path C:\work\agent-coding\ServiceBroker.NET
```

*(Note: If online `dotnet restore` fails on the pre-existing transitive `NU1903` advisory `GHSA-jhxf-6qff-p2jg` on `Microsoft.Bcl.Cryptography` `10.0.15`, restore with `dotnet restore /p:NuGetAudit=false` and execute `verify-dotnet10.ps1 -NoRestore`.)*

Confirm:
1. Active `dotnet --version` starts with `10.` (pinned by `global.json`).
2. `dotnet format --verify-no-changes --no-restore` exits `0`.
3. `dotnet build --no-restore` succeeds with **zero warnings** (`TreatWarningsAsErrors`, `RCS1060`, `IDE0130`, `GenerateDocumentationFile`, `EnablePackageValidation`).
4. Full `dotnet test --no-build` suite passes across Unit (including `ServiceBrokerAbstractionsUnitTests` and `ClientHealthCheckUnitTests`), SQL Server Integration, Performance, and Containerized E2E suites.

---

## Step 2: Static Cleanliness Checklist

Before launching reviewers, confirm:
1. **Zero Service-Locator pass-through properties** (`Options`, `ConnectionFactory`, `TransactionFactory`, `Transport`, `DialogPool`, `Subscriptions`, `MulticastPublish`) on `BrokerEngine`.
2. **Zero concrete `BrokerEngine` or `DialogPoolManager` constructor dependencies** in `BrokerGrpcService`, `EndpointReceiveCoordinator`, `DelayedRetryWorker`, `InitiatorBusCleanerWorker`, `ReplyEndpointManager`, `MulticastPublishEndpoint`, `DeadLetterRouter`, `ServiceBrokerHealthCheck`, or `ServiceBrokerManagementService`.
3. **Zero `ServiceBrokerClientHostedService` references** under `src/ServiceBroker.Net.Client/Health/` and **zero** concrete `AddSingleton<ServiceBrokerClientHostedService>()` registrations in `ServiceBrokerClientServiceCollectionExtensions.cs`.
4. **Zero ADO.NET/DDL** in `src/ServiceBroker.Net.Service/Broker/*.cs` and `WITH CLEANUP` exclusively in `ServiceBrokerManagementService.cs`.
5. **Zero CRLF line endings** across all modified/created `.cs` files.

---

## Step 3: Parallel Independent Read-Only Reviews

Once the deterministic gate is green, invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`), providing both with:
- [`docs/plans/item3-broker-abstractions-and-client-health/README.md`](./README.md) and `wave-1`..`wave-3` plan files
- [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Full gate output, static check output, and `git status --short`

Audit Focus:
- **Service Major #3:** `IDialogPool`, `ISubscriptionRegistry`, `IRequestCoordinator`, `ITopologyStateProvider`, `IBrokerMessageDispatcher`, `CachedDialogSlot` promotion, singleton forwarding in DI (zero duplicate `ReplyEndpointManager` / `IHostedService`), removal of Service-Locator properties/dead fields from `BrokerEngine`, and isolated DIP unit tests.
- **Client Major #3:** `IEndpointStreamStateProvider` + `EndpointStreamStateTracker` atomic state transitions, removal of duplicate state from `EndpointStreamSession`, elimination of concrete `ServiceBrokerClientHostedService` singleton registration, zero `EnablePackageValidation` breaks, and `ClientHealthCheckUnitTests` quality.

---

## Step 4: Review & Fix Loop (Max 3 Rounds)

If either reviewer returns `CHANGES_REQUESTED`:
1. Consolidate all `Blocker` and `Major` findings and send them to a sequential `dotnet-implementer` (`Workspace: "inherit"`).
2. Re-run the deterministic gate once fixes are applied.
3. Re-submit to every reviewer that returned `CHANGES_REQUESTED` via `send_message` until both return `PASS` (or escalate after 3 rounds).
