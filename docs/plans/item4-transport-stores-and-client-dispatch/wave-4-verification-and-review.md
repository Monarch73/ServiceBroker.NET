# Wave 4: Deterministic Gate, Verification & Independent Reviews

- **Execution Order:** Wave 4 of 4 (runs after Waves 1, 2, and 3 are complete).
- **Subagents:**
  1. `dotnet-qa` (`EnableWriteTools: true`, `Workspace: "inherit"`) — optional/if needed for test hardening; otherwise orchestrator runs `verify-dotnet10.ps1` directly.
  2. `dotnet-reviewer` (`EnableWriteTools: false`) & `dotnet-clean-reviewer` (`EnableWriteTools: false`) — run **in parallel** once the deterministic gate is green.
- **Prerequisites:** Read [`README.md`](./README.md) and [`wave-1-service-transaction-transport.md`](./wave-1-service-transaction-transport.md) through [`wave-3-client-scoped-dispatcher.md`](./wave-3-client-scoped-dispatcher.md).

---

## Step 1: Deterministic `.NET 10` Quality Gate

Run the repository verification script:

```powershell
pwsh C:\work\agent-coding\.agents\skills\dotnet10-orchestrator\scripts\verify-dotnet10.ps1 -Path C:\work\agent-coding\ServiceBroker.NET
```

Confirm:
1. Active `dotnet --version` starts with `10.` (pinned by `global.json`).
2. `dotnet format --verify-no-changes --no-restore` exits `0` (LF line endings, sorting, naming rules).
3. `dotnet build --no-restore` succeeds with **zero warnings** (`TreatWarningsAsErrors`, `RCS1060`, `IDE0130`, `GenerateDocumentationFile`, `EnablePackageValidation` on `Abstractions` and `Client`).
4. Full `dotnet test` suite passes (Unit tests including `ServiceTransportAndStoresUnitTests` and `ClientScopedDispatcherUnitTests`, plus Integration, Performance, and E2E suites if Docker/SQL Server is available).

---

## Step 2: Static Cleanliness Checklist

Before launching reviewers, confirm:
1. **Zero `SqlCommand`, `SqlConnection`, `SqlTransaction`, `TransactionScope`, or inline `CREATE QUEUE`/`DROP QUEUE` DDL** inside `src/ServiceBroker.Net.Service/Broker/`.
2. **Zero `using Microsoft.Data.SqlClient;`** inside `IServiceBrokerTransport.cs` and `ServiceBrokerSystemMessageHandler.cs`.
3. **Zero `is ClientBus` downcasts** anywhere inside `src/ServiceBroker.Net.Client/`.
4. **`WITH CLEANUP`** remains exclusively inside `ServiceBrokerManagementService.cs` (`ArchitectureGuardTests` green).
5. **Zero CRLF line endings** across all modified/created `.cs` files.

---

## Step 3: Parallel Independent Read-Only Reviews

Once the deterministic gate is green, invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`), providing both with:
- [`docs/plans/item4-transport-stores-and-client-dispatch/README.md`](./README.md) and `wave-1`..`wave-3` plan files
- [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Full `verify-dotnet10.ps1` output and `git status --short` / diff summary

Audit Focus:
- **Service Major #4:** `IBrokerTransactionFactory`/`IBrokerConnectionSession`/`IBrokerTransactionContext` lifecycle, `DialogPoolManager` single-autonomous-transaction `UPDLOCK, HOLDLOCK` atomicity, `TopologyScriptGenerator` dynamic reply DDL, `Persistence/` store cohesion, and `Broker/` isolation from ADO.NET.
- **Client Major #4:** `IScopedClientDispatcher`/`OutgoingMessageDispatcher`/`GrpcSendEndpoint` ISP/LSP compliance, scope safety when `IBus` is decorated or replaced, and zero regressions in `ClientBus`/`ScopedPublishEndpoint`/`ScopedSendEndpointProvider`.

---

## Step 4: Review & Fix Loop (Max 3 Rounds)

If either reviewer returns `CHANGES_REQUESTED`:
1. Consolidate all `Blocker` and `Major` findings and send them via `send_message` to the sequential `dotnet-implementer` (`Workspace: "inherit"`).
2. Re-run `verify-dotnet10.ps1` once fixes are applied.
3. Re-submit the updated diff to every reviewer that returned `CHANGES_REQUESTED` until both return `PASS` (or escalate to the user after 3 rounds).
