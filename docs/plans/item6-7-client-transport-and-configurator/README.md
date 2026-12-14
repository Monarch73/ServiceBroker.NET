# Item #6 & #7 Execution Plan: `GrpcBrokerTransport` & `ServiceBrokerClientConfigurator` Decomposition

- **Source Findings:**
  - [`docs/todo3.md`](../../todo3.md) — `ServiceBroker.Net.Client` **Major #6** (`GrpcBrokerTransport`, 626 lines) & **Major #7** (`ServiceBrokerClientConfigurator`, 427 lines)
  - [`docs/todo4.md`](../../todo4.md) — `ServiceBroker.Net.Client` **Major #2** & **Major #4**
- **Architecture Spec Reference:** [`docs/spec/03-architecture.md`](../../spec/03-architecture.md) §2.2, §4
- **C# 14 / .NET 10 Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Line Endings & Style:** All `.cs` and `.md` files MUST use LF (`\n`, zero CRLF), single file-scoped namespace matching folder (`IDE0130` / `IDE0161`), one top-level type per file (`RCS1060`), and `PascalCase` `const` / `static readonly` fields at the top of each type definition.

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1 and 2 MUST run **sequentially** via `dotnet-implementer` in `Workspace: "inherit"` so Wave 2 builds on Wave 1's verified baseline without workspace conflicts.
2. **Wave-Level Gate:** Run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`TreatWarningsAsErrors=true`), and `dotnet test --no-build --filter "TestCategory=Unit"` after every implementation wave (plus `dotnet pack --no-build` on `Abstractions` & `Client` to verify `<EnablePackageValidation>true</EnablePackageValidation>`).
3. **Final Gate & Parallel Dual Review (Wave 3):** Run static cleanliness checks + full deterministic suite (Unit + SQL Integration + Performance `Perf01`–`Perf07` + Containerized E2E `E2E01`–`E2E05`), followed by parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`).
4. **Known NuGet Audit Workaround:** Pre-existing transitive advisory `NU1903` on `Microsoft.Bcl.Cryptography` `10.0.15` causes plain online `dotnet restore` to fail under `TreatWarningsAsErrors=true`. Always restore using `dotnet restore /p:NuGetAudit=false` (do **not** edit `Directory.Packages.props`), and pass `--no-restore` to format/build commands.
5. **Zero-Trace Agent Hygiene:** Do NOT run `git commit` automatically, and never stage or commit `AGENTS.md`, `GEMINI.md`, or `.agents/`.

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Primary Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-client-grpc-transport-decomposition.md`](./wave-1-client-grpc-transport-decomposition.md) | `dotnet-implementer` (sequential) | Client Major #6: extract `GrpcProtoMapper.cs` (passing host name explicitly) and top-level `GrpcBrokerConsumeStream.cs` from [`GrpcBrokerTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs); consolidate 6x unary `RpcException` boilerplate via zero-allocation `ExecuteUnaryRpcAsync` helpers; update `Review2ClientFixesUnitTests.cs`; add unit tests in `ClientTransportAndConfiguratorSplitUnitTests.cs`. | Format + Build (0 warns) + Unit tests |
| **Wave 2** | [`wave-2-client-configurator-decomposition.md`](./wave-2-client-configurator-decomposition.md) | `dotnet-implementer` (sequential) | Client Major #7: extract top-level `ReceiveEndpointConfigurator.cs` (with non-mutating `Clone()`) and `ClientConfigurationValidator.cs` from [`ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs); make `BuildSnapshot` pure/idempotent over shallow private helpers; expand `ClientTransportAndConfiguratorSplitUnitTests.cs`. | Format + Build + Pack + Unit tests |
| **Wave 3** | [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Static cleanliness assertions, LF verification, full `.NET 10` test suite (Unit + SQL Integration + `Perf01`–`Perf07` + `E2E01`–`E2E05`), parallel read-only review + up to 3 fix rounds. | Full `358+` test suite + Dual `PASS` |

---

## Preserved Public API, Performance & Concurrency Invariants

1. **Zero Public API Breaks (`<EnablePackageValidation>true</EnablePackageValidation>`):** `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` expose no `internal` types publicly; keep all newly extracted `Transport/` and `Configuration/` types `internal` (tests access them via `<InternalsVisibleTo Include="ServiceBroker.Net.Tests" />`). Preserve `GrpcBrokerTransport` and `ServiceBrokerClientConfigurator` constructor/method signatures.
2. **Hot-Path Allocation & Zero-Copy Invariants (`Perf01`–`Perf07`):**
   - Preserve `UnsafeByteOperations.UnsafeWrap(...)` on all three outgoing byte-buffer mappings (`BrokerRequestMessage.EnvelopeJsonUtf8`, `OutgoingMessage.EnvelopeJsonUtf8`, `DeliveryAck.ResponseEnvelopeJsonUtf8`) and `ByteString.Memory` on incoming deliveries.
   - Keep `CreateTraceMetadata()` zero-alloc (`null`) when `Activity.Current` is null or empty.
   - Consolidated `ExecuteUnaryRpcAsync` helpers in `GrpcBrokerTransport` MUST NOT allocate lambdas/closures or eagerly interpolate `contextMessage` error strings on the RPC success path (use `static` delegates + value-tuple state, formatting `contextMessage` lazily only on `RpcException`).
3. **`GrpcBrokerConsumeStream` Concurrency & Disposal Invariants:**
   - Preserve `_writeLock` intentional non-disposal on `DisposeAsync()` (`DisposeWriteLockTimeout = 250ms`), preventing `ObjectDisposedException` when a timed-out hung `WriteAsync` later finishes and calls `_writeLock.Release()` (`Review2ClientFixesUnitTests:220-239`).
   - Preserve `_requestsCompleted` guard (`InvalidOperationException`), `CompleteRequestsAsync` exception/cancellation contract, and `ObjectDisposedException(nameof(GrpcBrokerConsumeStream))` error naming.
   - Preserve `GrpcBrokerTransport.ComputeTimeoutMs` and `GrpcBrokerTransport.ComputeGrpcDeadline` signatures (`ClientAndProtocolMajorUnitTests:174-201`, `ClientDuplicationAndConstantsUnitTests:99`).
4. **Pure `ServiceBrokerClientConfigurator.BuildSnapshot` Semantics:**
   - Preserve exact validation order and `ServiceBrokerConfigurationException` messages across options, endpoint regex, duplicates, consumer interface checks, and endpoint bounds (`ConcurrencyLimit`, `ReceiveBatchSize`, `PoisonRollbackThreshold`, `ReceiveWaitTimeout`).
   - Eliminate in-place mutation of `_endpoints` and `ReceiveEndpointConfigurator._consumerTypes` inside `BuildSnapshot` so repeated calls (even with different `IEndpointNameFormatter`s) or mid-build validation failures remain idempotent and side-effect-free.
