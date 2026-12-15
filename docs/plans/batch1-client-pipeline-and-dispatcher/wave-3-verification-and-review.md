# Wave 3: Static Cleanliness, Full Deterministic Gate & Independent Dual Review

- **Execution Order:** Wave 3 of 3 (runs after Waves 1 & 2 are complete).
- **Subagents:** Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the deterministic gate passes.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-client-outgoing-pipeline-and-request-factory.md`](./wave-1-client-outgoing-pipeline-and-request-factory.md), and [`wave-2-client-dispatcher-and-settlement-factory.md`](./wave-2-client-dispatcher-and-settlement-factory.md).

---

## Step 1: Static Cleanliness Verification Checklist

Run targeted checks across `src/` (excluding `bin/` and `obj/`):
1. **Deleted legacy files:**
   - `src/ServiceBroker.Net.Client/Runtime/GrpcSendEndpoint.cs` does NOT exist (replaced by `BrokerSendEndpoint.cs`).
   - `src/ServiceBroker.Net.Client/Runtime/DeliveryFailureSettlementFactory.cs` does NOT exist (replaced by `DeliverySettlementFactory.cs`).
2. **Dependency & complexity reductions verified:**
   - `OutgoingMessagePipeline.cs` is non-static (`sealed class`) and contains zero `EnterScope` helpers.
   - `ClientBus.cs` constructor takes 2 parameters (`IScopedClientDispatcher`, `RequestClientFactory`).
   - `ScopedRequestClient.cs` constructor takes 3 parameters (`IServiceProvider`, `ConsumeContextAccessor`, `RequestClientFactory`).
   - `MessageDispatcher.cs` contains zero inline `new DeliverySettlementRequest(...)` expressions and zero nested types outside its existing private delegate/attempt context (`ExecuteAttemptWithRetriesAsync` cleanly decomposed with `ExecuteSingleAttemptAsync` returning `ValueTask<DeliverySettlementRequest>`).
3. **One top-level type per file & LF line endings:**
   - Zero CRLF bytes (`0x0D 0x0A`) across every created or modified `.cs` and `.md` file; every file ends with LF (`0x0A`).
   - Zero compiler/analyzer warnings (`RCS1060`, `IDE0130`, `IDE0161`, `CA1050`, `CA2016`).

---

## Step 2: Full Deterministic `.NET 10` Quality Gate

1. Confirm active SDK version starts with `10.` (`dotnet --version` -> `10.0.401`).
2. Run plain `dotnet restore` (with default `NuGetAudit` enabled; verify zero `NU1903` or other audit diagnostics).
3. Run `dotnet format --verify-no-changes --no-restore` -> exit `0`.
4. Run `dotnet build --no-restore` -> `Build succeeded. 0 Warning(s), 0 Error(s)`.
5. Verify `<EnablePackageValidation>true</EnablePackageValidation>` via `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` (delete temporary pack output directory afterwards).
6. Run the **complete** test suite: `dotnet test --no-build --verbosity normal`:
   - Unit tests (including `ClientPipelineAndDispatcherRefactorUnitTests`, `ClientDispatcherAndBufferUnitTests`, `ClientScopedDispatcherUnitTests`, `ClientDuplicationAndConstantsUnitTests`, `Phase7RequestResponseUnitTests`, `Phase9ReliabilityUnitTests`, `Phase10ObservabilityUnitTests`, `Phase12ProductionReadinessUnitTests`)
   - SQL Server Integration tests (`Phase5`–`Phase12`, `Review3ServiceFixesIntegrationTests`)
   - Performance suite (`Perf01`–`Perf07`, confirming `Perf01` `filters=2` < `8,192 B/op` and < `0.5 ms/op`)
   - Containerized E2E suite (`E2E01`–`E2E05`)

---

## Step 3: Parallel Independent Read-Only Reviews

Invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`, `Workspace: "inherit"`), providing both with:
- [`README.md`](./README.md), [`wave-1-client-outgoing-pipeline-and-request-factory.md`](./wave-1-client-outgoing-pipeline-and-request-factory.md), [`wave-2-client-dispatcher-and-settlement-factory.md`](./wave-2-client-dispatcher-and-settlement-factory.md), and [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md)
- [`docs/todo4.md`](../../todo4.md)
- [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Static cleanliness output, `git status --short`, and full deterministic gate + test results (including `Perf01` allocation/latency metrics).

Audit Focus:
- **Client Major #1 (`OutgoingMessagePipeline` & `RequestClientFactory`):** Elimination of 13–16 parameter lists and constructor bloat across `ClientBus`, `ScopedRequestClient`, `OutgoingMessageDispatcher`, `BrokerSendEndpoint`, `BufferedSendEndpoint`, and `ClientConsumeContext<T>`; elimination of `EnterScope` duplication and `rawResponse` capture/mutation; Scrutor concrete `ClientBus` DI invariant & anti-downcast ISP invariants; lazy batch execution and `StartProduceActivity` semantics.
- **Client Major #3 (`MessageDispatcher` & `DeliverySettlementFactory`) + Minor #6 & Minor #9:** Shallow `ExecuteAttemptWithRetriesAsync` decomposition with `ValueTask` zero-alloc single-attempt fast path and immediate DI scope disposal before retry delay; centralized `DeliverySettlementFactory` + `DeliverySettlementRequest` static factories; `BrokerSendEndpoint` naming, `MessageEnvelopeMatcher` deduplication, constructor/dispatch null guards, and cancellation filter preservation.

---

## Step 4: Fix Loop (Max 3 Rounds) & Wrap-Up

1. If either reviewer returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding within Batch 1 scope:
   - Dispatch a sequential `dotnet-implementer` (`Workspace: "inherit"`) to resolve all `Blocker`/`Major` findings.
   - Re-run deterministic format, build, pack, and affected/full tests.
   - Re-submit to the reviewer(s) via `send_message` until both return `PASS` (or escalate after 3 rounds).
2. Leave the repository uncommitted (`git commit` is NEVER run by agents), verify zero unintended edits to `AGENTS.md` / `.agents/` and zero leftover `obj/pack-check`, and present a concise summary + a suggested one-line git commit message.
