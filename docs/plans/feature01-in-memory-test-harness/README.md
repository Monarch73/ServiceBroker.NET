# Feature 01 Execution Plan: In-Memory Test Harness (`ServiceBroker.Net.Testing` / `ITestHarness`)

- **Source Specification:** [`docs/fullfeature/01-in-memory-test-harness.md`](../../fullfeature/01-in-memory-test-harness.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Line Endings & Style:** LF (`\n`, zero CRLF), trailing LF, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`).

---

## Architectural Decisions & Preserved Invariants

1. **Zero Public API Bloat on `ServiceBroker.Net.Client`:**
   - Add `<InternalsVisibleTo Include="ServiceBroker.Net.Testing" />` in [`src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`](../../../src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj).
   - Keep `IBrokerGrpcTransport`, `IBrokerConsumeStream`, and other internal `Client` transport/config types `internal`. Make zero runtime behavior changes to `Abstractions` or `Client` (`<EnablePackageValidation>true</EnablePackageValidation>` stays clean).
2. **Packable Library Hygiene (`ServiceBroker.Net.Testing`):**
   - New project [`src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj`](../../../src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj) with `<IsPackable>true</IsPackable>`, `<EnablePackageValidation>true</EnablePackageValidation>`, `<GenerateDocumentationFile>true</GenerateDocumentationFile>`, `<PackageReadmeFile>README.md</PackageReadmeFile>`, `<InternalsVisibleTo Include="ServiceBroker.Net.Tests" />`.
   - Zero new external NuGet packages in `Directory.Packages.props`.
   - Zero references to `Microsoft.Data.SqlClient`, `ServiceBroker.Net.Service`, or `ServiceBroker.Net.TestBench`.
3. **Dual-Mode Observation & Virtual-Time Safety:**
   - Register internal `HarnessConsumeObserverFilter : IConsumeFilter` as the first global consume filter in `AddServiceBrokerTestHarness(...)` so `Consumed`, `Faulted`, and `GetConsumerHarness<TConsumer>()` capture the exact deserialized message, bound consumer types, retry/redelivery attempts, and exception instance before rethrowing untouched.
   - Support overriding an already-configured `AddServiceBrokerClient(...)` registration (remove any existing `IBrokerGrpcTransport` descriptor before registering `InMemoryBrokerGrpcTransport`, plus transport-level `ACK`/`NACK` fallback observation when `HarnessConsumeObserverFilter` was not registered).
   - **Critical `TimeProvider` Rule:** Probe wait timeouts (`TestTimeout` / `TestInactivityTimeout` in `MessageProbeListBase<TItem>`) MUST use wall-clock `TimeProvider.System` with event-driven `TaskCompletionSource` wakeup (zero polling loops) so tests using a frozen manual/`FakeTimeProvider` never deadlock. Broker timers (delayed redelivery, request timeout, lease expiry, timestamps) use the harness's configured `TimeProvider`.

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1, 2, and 3 MUST run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After each wave, run `dotnet --version` (`10.`), `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --filter TestCategory=Unit` sequentially (Wave 1 also runs `dotnet restore`).
3. **Final Gate & Parallel Dual Review (Wave 4):** Run `dotnet restore`, format, build, `dotnet pack --no-build` on `Testing`, `Abstractions`, and `Client`, inspect `ServiceBroker.Net.Testing.*.nupkg` `.nuspec`, verify LF endings, run unit tests (and full suite if Docker is available), then launch parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` (`EnableWriteTools: false`).
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never touch `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-project-and-transport.md`](./wave-1-project-and-transport.md) | `dotnet-implementer` (sequential) | Scaffold `ServiceBroker.Net.Testing`, solution/project refs, `TestHarnessOptions`, and `Transport/` core (`InMemoryBrokerState`, queue, stream, transport, delayed redelivery scheduler). | Restore + Format + Build + Unit tests |
| **Wave 2** | [`wave-2-probes-and-harness.md`](./wave-2-probes-and-harness.md) | `dotnet-implementer` (sequential) | Public probe contracts & records, `ITestHarness`, `IConsumerTestHarness<TConsumer>`, `AddServiceBrokerTestHarness`, `Observation/`, and `Runtime/ServiceBrokerTestHarness`. | Format + Build + Unit tests |
| **Wave 3** | [`wave-3-virtual-time-poison-and-tests.md`](./wave-3-virtual-time-poison-and-tests.md) | `dotnet-implementer` (sequential) | Virtual `TimeProvider` timers, `InjectRawEnvelopeAsync`, `SimulatePoisonGuard` / `SimulateDeliveryAbandonAsync`, package `README.md`, `ArchitectureGuardTests`, `ManualTimeProvider`, and `InMemoryTestHarnessUnitTests`. | Format + Build + Unit tests |
| **Wave 4** | [`wave-4-verification-and-review.md`](./wave-4-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Full `.NET 10` gate, `.nupkg`/`.nuspec` check, LF checks, parallel dual read-only review + up to 3 fix rounds. | Full gate + Dual `PASS` |
