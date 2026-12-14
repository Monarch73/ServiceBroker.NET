# Wave 5: Static Cleanliness, Full Deterministic Gate & Independent Dual Review

- **Execution Order:** Wave 5 of 5 (runs after Waves 1–4 are complete).
- **Subagents:** Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the deterministic gate passes.
- **Prerequisites:** Read [`README.md`](./README.md) and [`wave-1`](./wave-1-service-consume-session-abstraction.md) through [`wave-4`](./wave-4-client-consume-stream-worker.md).

---

## Step 1: Static Cleanliness Verification Checklist

Run targeted checks across `src/` (excluding `bin/` and `obj/`):
1. **Zero gRPC / Protobuf in `Service/Broker/`:**
   - `BrokerDirectory_ContainsZeroGrpcOrProtobufReferences` passes in `ServiceTransportAndStoresUnitTests`.
   - Zero occurrences of `Grpc.Core`, `Google.Protobuf`, `ServiceBroker.Net.Protocol.V1`, `RpcException`, `IAsyncStreamReader`, `IServerStreamWriter`, or `ServerCallContext` in `src/ServiceBroker.Net.Service/Broker/*.cs`.
2. **Zero nested types remaining in decomposed God classes:**
   - `EndpointReceiveCoordinator.cs` contains zero nested classes/records/enums and stays cleanly slimmed (~260–340 lines).
   - `ServiceBrokerClientHostedService.cs` contains zero nested classes (`EndpointStreamSession`, `StreamRuntimeState` removed) and stays cleanly slimmed (~160–200 lines).
3. **Adjacent in-file fixes verified:**
   - `GrpcConsumeStreamSession.SendLeaseExtendedAsync` catches closed-stream exceptions (`OperationCanceledException or InvalidOperationException or IOException or RpcException or ObjectDisposedException`).
   - `ConsumeStreamWorker` checks `deliveryTracker.IsRequestsClosing` before dispatching deliveries after `CompleteRequestsAsync()`.
   - Zero `_ = ex;` in `DeliveryLeaseHeartbeater.cs` or `ConsumeStreamWorker.cs`.
   - `EventId 2005` (`ServiceBrokerClientHostedService.cs`) and `EventId 4004` (`ConsumeStreamWorker.cs`) use `long` duration parameters.
4. **Cross-platform LF line endings & single type per file:**
   - Zero CRLF bytes (`0x0D 0x0A`) across every created or modified `.cs` and `.md` file.
   - Zero compiler/analyzer warnings (`RCS1060`, `IDE0130`, `IDE0161`, `CS1591`, `CA2016`).

---

## Step 2: Full Deterministic `.NET 10` Quality Gate

1. Confirm active SDK version starts with `10.` (`dotnet --version` -> `10.0.401`).
2. Restore with `dotnet restore /p:NuGetAudit=false` (avoiding pre-existing transitive `NU1903` advisory `GHSA-jhxf-6qff-p2jg` on `Microsoft.Bcl.Cryptography` `10.0.15`; do **not** run `verify-dotnet10.ps1` without `-NoRestore`).
3. Run `dotnet format --verify-no-changes --no-restore` -> exit `0`.
4. Run `dotnet build --no-restore` -> `Build succeeded. 0 Warning(s), 0 Error(s)`.
5. Verify `<EnablePackageValidation>true</EnablePackageValidation>` via `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client`.
6. Run the **complete** test suite: `dotnet test --no-build --verbosity normal`:
   - Unit tests (including `EndpointReceiveCoordinatorSplitUnitTests`, `ClientHostedServiceSplitUnitTests`, `ServiceEngineMajorUnitTests`, `ServiceTransportAndStoresUnitTests`, `ClientHealthCheckUnitTests`)
   - SQL Server Integration tests (`Phase5`–`Phase12`, `Review3ServiceFixesIntegrationTests`, etc.)
   - Performance suite (`Perf01`–`Perf07`, including `Perf01` allocation/latency bounds and `Perf07` flat memory soak)
   - Containerized E2E suite (`E2E01`–`E2E05`)

---

## Step 3: Parallel Independent Read-Only Reviews

Invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`), providing both with:
- [`README.md`](./README.md) and `wave-1`..`wave-4` plan documents
- [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Static cleanliness output, `git status --short`, and full deterministic gate + test results (including `Perf01`–`Perf07` metrics).

Audit Focus:
- **Service Major #1:** Clean `IConsumeDeliverySession` boundary between `Grpc/` (`GrpcConsumeStreamSession`) and `Broker/` (`EndpointReceiveCoordinator`, `EndpointReceiveWorker`, `MessageSettlementProcessor`, `CreditWindow`, `PendingDelivery`); zero `Grpc`/`Protobuf` imports in `Broker/`; savepoint-before-`MarkDelivered` invariant; `ensureXactAbortOff: true`; `_writeLock` lifetime across draining; closed-stream `Heartbeat` write safety; preserved EventIds and `EndpointReceiveCoordinator` public API.
- **Client Major #1:** Clean decomposition into `ConsumeStreamWorker`, `DeliveryExecutionCoordinator`, `DeliveryLeaseHeartbeater`, `StreamDeliveryTracker`, and thin `ServiceBrokerClientHostedService`; graceful shutdown late-delivery race fix (`requestsClosing`); `long` EventId duration parameters (`2005`/`4004`); monotonic `RecordLeaseExpiry`; unconditional `finally` cleanup (`Perf07`); non-blocking outage startup; `IHostedService`-only registration (never concrete singleton); zero public NuGet API breaks.

---

## Step 4: Fix Loop (Max 3 Rounds) & Wrap-Up

1. If either reviewer returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding:
   - Dispatch a sequential `dotnet-implementer` (`Workspace: "inherit"`) to resolve the findings.
   - Re-run deterministic format, build, and affected/full tests.
   - Re-submit to the reviewer(s) via `send_message` until both return `PASS` (escalate if unresolved after 3 rounds).
2. Leave the repository uncommitted (`git commit` is NEVER run by agents), verify zero unintended edits to `AGENTS.md` / `.agents/`, and provide the user with a concise summary + a suggested one-line git commit message.
