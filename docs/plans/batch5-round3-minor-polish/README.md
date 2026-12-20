# Batch 5 Execution Plan: Round 3 Minor Polish Sweep (All 18 Minors + 3 Bonus Items)

- **Source Findings:** [`docs/todo5.md`](../../todo5.md) — **all 9 `ServiceBroker.Net.Client` Minors** and **all 9 `ServiceBroker.Net.Service` Minors**, plus 3 small non-blocking bonus items from Batch 3 & Batch 4 reviews (`ReplyReceiveWorker.DetectFaultEnvelope`, `DialogPoolManager.RecoverBrokenSlotAsync`, `GET /api/v1/subscriptions` `.ProducesProblem(404)`).
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md) and [`03-architecture.md`](../../spec/03-architecture.md).
- **Line Endings & Style:** LF (`\n`, zero CRLF), trailing LF, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, and full XML docs on `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`).

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1, 2, and 3 MUST run **sequentially** via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After each wave, run `dotnet --version` (`10.`), `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --filter "TestCategory=Unit"` sequentially (Wave 1 also runs `dotnet pack --no-build` on `Client`).
3. **Final Gate & Parallel Dual Review (Wave 4):** Run static cleanliness & LF checks + complete sequential `.NET 10` gate (plain `dotnet restore`, format, build, `dotnet pack --no-build` on `Abstractions` & `Client`, full `dotnet test --no-build --verbosity normal` covering Unit, SQL Integration, `Perf01`–`Perf07`, and `E2E01`–`E2E05`), followed by parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`).
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never touch `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Primary Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-client-minors.md`](./wave-1-client-minors.md) | `dotnet-implementer` (sequential) | All 9 `ServiceBroker.Net.Client` Minors (`#1`–`#9`) + Wave 1 tests in `Round3MinorPolishUnitTests.cs`. | Format + Build + Pack (`Client`) + Unit tests |
| **Wave 2** | [`wave-2-service-core-minors.md`](./wave-2-service-core-minors.md) | `dotnet-implementer` (sequential) | `ServiceBroker.Net.Service` Minors `#1`, `#2`, `#3`, `#5`, `#6`, `#9` + 2 Batch 3 bonus fixes + Wave 2 tests. | Format + Build + Unit tests |
| **Wave 3** | [`wave-3-service-webui-health-and-contracts.md`](./wave-3-service-webui-health-and-contracts.md) | `dotnet-implementer` (sequential) | `ServiceBroker.Net.Service` Minors `#4`, `#7`, `#8` + Batch 4 bonus fix + Wave 3 tests. | Format + Build + Unit tests |
| **Wave 4** | [`wave-4-verification-and-review.md`](./wave-4-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Static cleanliness, LF checks, full `.NET 10` suite (Unit + SQL Integration + `Perf01`–`Perf07` + `E2E01`–`E2E05`), parallel dual review + up to 3 fix rounds. | Full suite + Dual `PASS` |

---

## Preserved Binary-Compatibility, Concurrency, DAG & Test Invariants

1. **Client Package Validation (`<EnablePackageValidation>true</EnablePackageValidation>`):**
   - Preserve `ServiceBrokerClientOptions.ConfigureGrpcChannel` signature and runtime keep-alive precedence (document precedence; do NOT pre-create `SocketsHttpHandler` before callback).
   - Preserve `ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes` as a `public static int` property (also enforced by [`ClientDuplicationAndConstantsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientDuplicationAndConstantsUnitTests.cs)).
2. **Client Drain & Log-Category Invariants:**
   - Preserve all 4 `ConsumeStreamWorker.PumpStreamEventsAsync` exit-path cancellation/drain semantics identically.
   - Keep `ServiceBrokerClientHostedService` registered ONLY via `AddHostedService<ServiceBrokerClientHostedService>()` (enforced by [`ClientHealthCheckUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientHealthCheckUnitTests.cs)).
3. **Service Layered Namespace DAG (`ArchitectureGuardTests`):**
   - `ServiceBrokerTransportExtensions` lives in `ServiceBroker.Net.Service.Transport` (depends only on `Transport` + `Infrastructure`), never `Broker`.
   - `ServiceBrokerHealthCheck` switches from `ISqlConnectionFactory` to `IBrokerCatalogStore` (`Health -> Persistence` already permitted) while preserving its **single** `public` constructor (asserted by [`ServiceCoordinatorAndReplyDecompositionUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceCoordinatorAndReplyDecompositionUnitTests.cs)).
4. **Retained Test Helper:**
   - Keep `internal static SqlBrokerTransactionContext.Wrap(...)` (21 active integration test call sites across 4 test files via `InternalsVisibleTo`).
