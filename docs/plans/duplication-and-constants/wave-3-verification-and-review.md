# Wave 3: Deterministic Gate, Verification & Independent Reviews

- **Execution Order:** Wave 3 of 4 (runs after Waves 1, 2A, and 2B are complete).
- **Subagents:**
  1. `dotnet-qa` (`EnableWriteTools: true`, `Workspace: "inherit"`) — deterministic verification & integration test check (if SQL Server/Docker is available).
  2. `dotnet-reviewer` (`EnableWriteTools: false`) & `dotnet-clean-reviewer` (`EnableWriteTools: false`) — run **in parallel** once the deterministic gate is green.
- **Prerequisites:** Read [`README.md`](./README.md) and [`wave-1-abstractions.md`](./wave-1-abstractions.md) through [`wave-2b-client.md`](./wave-2b-client.md).

---

## Step 1: Deterministic `.NET 10` Quality Gate

Run the repository verification script:

```powershell
pwsh C:\work\agent-coding\.agents\skills\dotnet10-orchestrator\scripts\verify-dotnet10.ps1 -Path C:\work\agent-coding\ServiceBroker.NET
```

Confirm:
1. Active `dotnet --version` starts with `10.` (pinned by `global.json`).
2. `dotnet format --verify-no-changes` exits `0` (LF line endings, sorting, naming rules).
3. `dotnet build` succeeds with **zero warnings** (`TreatWarningsAsErrors`, `RCS1060`, `IDE0130`, `GenerateDocumentationFile`, `EnablePackageValidation` on `Abstractions` and `Client`).
4. All unit tests pass (including `ArchitectureGuardTests`, `ServiceDuplicationAndConstantsUnitTests`, `ClientDuplicationAndConstantsUnitTests`).

---

## Step 2: Regression & Integration Test Checklist

Verify the following required regression coverage exists and passes:

- **Service (`ServiceDuplicationAndConstantsUnitTests.cs`):**
  - `RequestFaultEnvelopeFactory` scrubs secrets and truncates fault messages to `FaultMetadata.MaxFaultMessageLength` (`2_048`) consistently for both `EndpointReceiveCoordinator` and `BrokerGrpcService`.
  - `SqlQueueReceiveLoop` runs post-commit actions strictly after commit and computes backoff on transient failures.
  - `TopologyModel` canonical naming and parsing helpers round-trip endpoint, DLQ, and reply names.
  - `SqlServerTransportOptionsValidator` and `ManagementOptionsValidator` validate new defaults and bounds (including `DefaultDeadLetterPeekCount <= MaxDeadLetterPeekCount`).
  - `ServiceBrokerLogEventIds` has zero duplicate numeric EventIds across the `4000` worker/pool range.
- **Client (`ClientDuplicationAndConstantsUnitTests.cs`):**
  - `OutgoingMessagePipeline` records `ActivityStatusCode.Error` when buffered `ClientConsumeContext` publish/send fails.
  - `traceparent` matches `producer.Id` for single and batch sends/publishes.
  - Empty `PublishBatchAsync` / `SendBatchAsync` emits zero phantom Producer Activities.
  - Direct send/publish/request metrics record only after transport success; buffered operations emit zero metrics during buffering.
  - `PolymorphicPayloadDeserializer` resolves concrete assignable types and falls back to `typeof(T)` for unmapped/abstract/interface types.
  - `ServiceBrokerClientOptions` validates `GrpcKeepAlivePingDelay` and `GrpcKeepAlivePingTimeout` (`> TimeSpan.Zero`).
- **Integration Suite (if Docker / SQL Server is available in the environment):**
  - `Review3ServiceFixesIntegrationTests` (explicitly validates updated `DeadLetterRouter` tests and least-privilege health check behavior)
  - `Phase7RequestResponseIntegrationTests`
  - `Phase9ReliabilityIntegrationTests`
  - `Phase10ObservabilityIntegrationTests`
  - `Phase11ManagementIntegrationTests`

---

## Step 3: Parallel Independent Read-Only Reviews

After the deterministic gate passes, launch **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`), providing both with:
- [`docs/plans/duplication-and-constants/README.md`](./README.md) and `wave-1`..`wave-2b` plan files
- [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- The deterministic gate output and full `git diff` / changed file list

Audit Checklist:
- Confirm all Item #5 duplication sites in `Service` and `Client` are cleanly consolidated without behavioral regressions.
- Confirm zero mid-file/in-method constants remain in `Abstractions`, `Service`, and `Client`, and all constants/options follow the recorded decisions.
- Confirm `ManagementOptions` exposes the DLQ caps with `ManagementOptionsValidator` and `DeadLetterRouter` no longer implements `IDisposable`.

---

## Step 4: Review & Fix Loop (Max 3 Rounds)

If either reviewer returns `CHANGES_REQUESTED`:
1. Consolidate all `Blocker` and `Major` findings and send them via `send_message` to the sequential `dotnet-implementer`.
2. Re-run `verify-dotnet10.ps1` once fixes are applied.
3. Re-submit the updated diff to every reviewer that returned `CHANGES_REQUESTED` until both return `PASS` (or escalate to the user after 3 rounds).
