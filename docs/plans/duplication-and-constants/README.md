# Duplication & Constants Remediation Plan

> **Scope:** Remediate **Item #5 (duplicated logic)** in both `src/ServiceBroker.Net.Service` and `src/ServiceBroker.Net.Client` (from [`docs/todo3.md`](../../todo3.md)), plus eliminate mid-file/in-method constants and scattered magic literals across `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Service`, and `ServiceBroker.Net.Client`.

---

## Recorded User Decisions

1. **Expose Management DLQ & operation caps on `ManagementOptions`:**
   - Expose `DefaultDeadLetterPeekCount`, `MaxDeadLetterPeekCount`, `MaxDeadLetterReplayCount`, `MaxDeadLetterPurgeCount`, `MaxDialogCleanupCount`, and `MaxTransmissionQueueErrorsCount` as configurable properties on `ManagementOptions` (with safe defaults), backed by a new `ManagementOptionsValidator` wired to `.ValidateOnStart()`.
2. **Remove `IDisposable` from `DeadLetterRouter`:**
   - Once the dead `_dlqHandles`, `_dlqLocks`, and `GetOrCreateDlqDialogAsync` fallback path is deleted and `DialogPoolManager` is required, remove `: IDisposable` and `Dispose()` from `DeadLetterRouter` and update all 9 `using` / `IDisposable[]` test call sites (plus the 4 test sites missing `DialogPoolManager`).
3. **Execute `dotnet-implementer` subagents sequentially:**
   - Run all implementation waves **sequentially** in `Workspace: "inherit"` (**Wave 1 → Wave 2A → Wave 2B → Wave 3**) so subagents never interfere or conflict on shared files or tests.

---

## Sequential Wave Roadmap

| Order | Wave | Target Scope | Plan Document | Execution Mode |
|---|---|---|---|---|
| 1 | Wave 1 | `ServiceBroker.Net.Abstractions` shared constants & hoisted constants | [`wave-1-abstractions.md`](./wave-1-abstractions.md) | Sequential (`Workspace: "inherit"`) |
| 2 | Wave 2A | `ServiceBroker.Net.Service` constants, `ManagementOptions`, `SqlServerTransportOptions`, & Major #5 deduplication | [`wave-2a-service.md`](./wave-2a-service.md) | Sequential (`Workspace: "inherit"`) |
| 3 | Wave 2B | `ServiceBroker.Net.Client` defaults, `ServiceBrokerClientOptions`, & Major #5 deduplication | [`wave-2b-client.md`](./wave-2b-client.md) | Sequential (`Workspace: "inherit"`) |
| 4 | Wave 3 | Regression tests, deterministic `.NET 10` gate, & parallel independent reviews | [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md) | Gate + Read-only parallel reviewers |

---

## Global Non-Negotiable Guardrails

Every subagent (`dotnet-implementer`, `dotnet-qa`, `dotnet-reviewer`, `dotnet-clean-reviewer`) MUST enforce these rules:

1. **Toolchain & Build Strictness:**
   - Confirm `dotnet --version` starts with `10.` (pinned via [`global.json`](../../../global.json)).
   - Respect [`Directory.Build.props`](../../../Directory.Build.props): `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, `AnalysisLevel=latest-recommended`, `RCS1060` (one top-level type per file), `IDE0130`/`IDE0161` (single file-scoped namespace matching folder structure), and LF line endings ([`.editorconfig`](../../../.editorconfig), [`.gitattributes`](../../../.gitattributes)).
2. **Constant & Static Field Placement and Naming (`.editorconfig`):**
   - `const` and `static readonly` fields MUST use `PascalCase` and be declared at the **top of the type definition**—never inside methods or below methods/constructors.
   - Non-readonly `private static` fields MUST use `s_camelCase`; `private` instance fields MUST use `_camelCase`.
3. **NuGet Package Validation & XML Docs:**
   - [`ServiceBroker.Net.Abstractions.csproj`](../../../src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj) and [`ServiceBroker.Net.Client.csproj`](../../../src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj) enable `<EnablePackageValidation>true</EnablePackageValidation>` and `<GenerateDocumentationFile>true</GenerateDocumentationFile>`.
   - All public additions MUST be strictly additive and include XML documentation comments.
   - **NEVER** change existing public member kinds or signatures (for example, keep `ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes` as a `public static int` property, not a `const` field).
4. **Architecture, Reflection & Behavioral Test Guards:**
   - [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs): asserts `ServiceBrokerClientDefaults` baseline values (`http://localhost:5001`, `4 * 1024 * 1024`) and enforces that `WITH CLEANUP` appears ONLY in `ServiceBrokerManagementService.cs`.
   - [`ServiceEngineMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs): reflects private fields `BrokerEngine._initialized` (line 61) and `BrokerEngine._registeredEndpoints` (line 71)—keep these field names intact.
   - [`ClientAndProtocolMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientAndProtocolMajorUnitTests.cs): asserts `GrpcBrokerTransport.ComputeGrpcDeadline` adds exact `+5s` deadline headroom (lines 176–184)—keep `5s` as an internal constant, not a modified default.
   - Asserted `LoggerMessage` EventIds (`1001`, `1002`, `1004`, `5001`) MUST stay unchanged (none assert on the colliding `4001`/`4002` IDs).
   - Existing internal constructors (`ClientConsumeContext<T>`, `MessageDispatcher`) and internal helper entry points (`BrokerGrpcService.CreateRequestFaultResult`, `ServiceBrokerManagementService.ExtractEndpointNameFromServiceOrQueue`, `ReplyEndpointManager.RequestFaultMessageTypeUrn`) MUST stay compatible or delegate cleanly.

---

## Key Reference Documents

- Findings baseline: [`docs/todo3.md`](../../todo3.md)
- Solution architecture spec: [`docs/spec/03-architecture.md`](../../spec/03-architecture.md)
- C# 14 / .NET 10 coding standards: [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Deterministic quality gate script: [`.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1`](../../../../.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1)
