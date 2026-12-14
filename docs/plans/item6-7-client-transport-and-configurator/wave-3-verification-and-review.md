# Wave 3: Static Cleanliness, Full Deterministic Gate & Independent Dual Review

- **Execution Order:** Wave 3 of 3 (runs after Waves 1 & 2 are complete).
- **Subagents:** Read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`) launched **in parallel** once the deterministic gate passes.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-client-grpc-transport-decomposition.md`](./wave-1-client-grpc-transport-decomposition.md), and [`wave-2-client-configurator-decomposition.md`](./wave-2-client-configurator-decomposition.md).

---

## Step 1: Static Cleanliness Verification Checklist

Run targeted checks across `src/` (excluding `bin/` and `obj/`):
1. **No remaining nested types:**
   - `src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs` contains zero nested types and zero inline `ToSettlementFrame` / `TryToConsumeServerEvent` serialization logic; all 6 unary RPC methods route through `ExecuteUnaryRpcAsync`.
   - `src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs` contains zero nested types and zero in-place `_endpoints` mutations inside `BuildSnapshot`.
2. **Isolated machine-name dependency:**
   - `GrpcProtoMapper.cs` contains zero references to `Environment.MachineName` (host name passed explicitly).
3. **One top-level type per file & LF line endings:**
   - Zero CRLF bytes (`0x0D 0x0A`) across every created or modified `.cs` and `.md` file.
   - Zero compiler/analyzer warnings (`RCS1060`, `IDE0130`, `IDE0161`, `CS1591`, `CA2016`).

---

## Step 2: Full Deterministic `.NET 10` Quality Gate

1. Confirm active SDK version starts with `10.` (`dotnet --version` -> `10.0.401`).
2. Restore with `dotnet restore /p:NuGetAudit=false` (avoiding pre-existing transitive `NU1903` advisory `GHSA-jhxf-6qff-p2jg` on `Microsoft.Bcl.Cryptography` `10.0.15`).
3. Run `dotnet format --verify-no-changes --no-restore` -> exit `0`.
4. Run `dotnet build --no-restore` -> `Build succeeded. 0 Warning(s), 0 Error(s)`.
5. Verify `<EnablePackageValidation>true</EnablePackageValidation>` via `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` (delete temporary pack output directory afterwards).
6. Run the **complete** test suite: `dotnet test --no-build --verbosity normal`:
   - Unit tests (including `ClientTransportAndConfiguratorSplitUnitTests`, `Review2ClientFixesUnitTests`, `ClientAndProtocolMajorUnitTests`, `ClientDuplicationAndConstantsUnitTests`, `Phase9ReliabilityUnitTests`)
   - SQL Server Integration tests (`Phase5`–`Phase12`, `Review3ServiceFixesIntegrationTests`)
   - Performance suite (`Perf01`–`Perf07`, including `Perf02` latency, `Perf03` throughput, and `Perf07` flat memory soak)
   - Containerized E2E suite (`E2E01`–`E2E05`)

---

## Step 3: Parallel Independent Read-Only Reviews

Invoke **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** **in parallel** (`EnableWriteTools: false`), providing both with:
- [`README.md`](./README.md), [`wave-1-client-grpc-transport-decomposition.md`](./wave-1-client-grpc-transport-decomposition.md), and [`wave-2-client-configurator-decomposition.md`](./wave-2-client-configurator-decomposition.md)
- [`docs/todo4.md`](../../todo4.md)
- [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Static cleanliness output, `git status --short`, and full deterministic gate + test results (including `Perf02`/`Perf03`/`Perf07`).

Audit Focus:
- **Client Major #6 (`GrpcBrokerTransport` decomposition):** `GrpcBrokerConsumeStream` top-level promotion preserving `_writeLock` non-disposal & `_requestsCompleted` invariants; `GrpcProtoMapper` preserving zero-copy `UnsafeByteOperations.UnsafeWrap` and explicit `clientHostName`; zero-allocation unary `ExecuteUnaryRpcAsync` consolidation across all 6 unary methods; `RequestAsync` `DeadlineExceeded -> RequestTimeoutException` behavior; `CreateTraceMetadata` null fast-path.
- **Client Major #7 (`ServiceBrokerClientConfigurator` decomposition):** `ReceiveEndpointConfigurator` promotion & `Clone()`, `ClientConfigurationValidator` exact bounds & exception messages, pure/idempotent `BuildSnapshot` across repeated invocations and failure rollback, and zero public API regression under `EnablePackageValidation`.

---

## Step 4: Fix Loop (Max 3 Rounds) & Wrap-Up

1. If either reviewer returns `CHANGES_REQUESTED` with any `Blocker` or `Major` finding within the Item #6 / #7 scope:
   - Dispatch a sequential `dotnet-implementer` (`Workspace: "inherit"`) to resolve the findings.
   - Re-run deterministic format, build, pack, and affected/full tests.
   - Re-submit to the reviewer(s) via `send_message` until both return `PASS` (or escalate after 3 rounds).
2. Leave the repository uncommitted (`git commit` is NEVER run by agents), verify zero unintended edits to `AGENTS.md` / `.agents/`, and provide a concise summary + a suggested one-line git commit message.
