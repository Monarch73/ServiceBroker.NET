# Item #4 Remediation Plan: Service Transport/Stores & Client Scoped Dispatch

> **Scope:** Remediate **Item #4** in [`docs/todo3.md`](../../todo3.md) (*Consolidated Clean Code & Clean Architecture Review*):
> - **Service Major #4:** Leaky `IServiceBrokerTransport` (requiring sealed `SqlConnection`/`SqlTransaction`) and raw `SqlCommand` (16 sites), `TransactionScope(TransactionScopeOption.Suppress)` (11 sites), and inline `CREATE/DROP QUEUE/SERVICE` DDL scattered across `src/ServiceBroker.Net.Service/Broker/`.
> - **Client Major #4:** LSP/DIP violation via `bus is ClientBus` downcasting in `ScopedPublishEndpoint` (3 sites) and `ScopedSendEndpointProvider` (1 site), which silently breaks ambient DI scope propagation when `IBus` is decorated or replaced.

---

## Architectural & Execution Decisions

1. **Sequential `dotnet-implementer` Execution (`Workspace: "inherit"`):**
   - Execute all implementation waves **sequentially** (**Wave 1 → Wave 2 → Wave 3 → Wave 4**) so subagents never collide on shared files or tests.
2. **Service Transaction Triad (`public` interfaces in `Transport/`, `internal sealed` SQL implementations):**
   - Introduce `IBrokerTransactionFactory`, `IBrokerConnectionSession`, and `IBrokerTransactionContext` under `src/ServiceBroker.Net.Service/Transport/`.
   - A persistent session abstraction (`IBrokerConnectionSession`) is required alongside `IBrokerTransactionContext` because `EndpointReceiveCoordinator` and `SqlQueueReceiveLoop` hold one open `SqlConnection` across many `ReadCommitted` transactions (`EnsureXactAbortOffAsync` once on open + `ClearPool` on transient transport errors).
   - Making the interfaces `public` (consistent with `IServiceBrokerTransport`, `ISqlConnectionFactory`, `ITopologyModel`) prevents `CS0051` on public `Broker/*` signatures while removing `Microsoft.Data.SqlClient` from `IServiceBrokerTransport`, `ServiceBrokerSystemMessageHandler`, and `Broker/`.
3. **Service Persistence Stores (`public` interfaces/DTOs + `internal sealed` SQL implementations in `Persistence/`):**
   - Introduce `IDialogPoolStore` (including `GetHealthyConversationHandlesAsync` for `MulticastPublishEndpoint`), `ISubscriptionStore`, `IDelayedRetryStore`, and `IDynamicReplyTopologyStore` under `src/ServiceBroker.Net.Service/Persistence/`.
   - Move dynamic reply `CREATE/DROP QUEUE/SERVICE` DDL generation out of `ReplyEndpointManager` into [`TopologyScriptGenerator.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyScriptGenerator.cs).
   - `Broker/` classes MUST NOT instantiate concrete `Sql*` stores or transaction classes; directly update the affected test files in `ServiceBroker.Net.Tests` rather than adding DIP-leaking concrete defaults.
4. **Client Scoped Dispatcher (`internal` types in `Runtime/`):**
   - Extract strictly ISP-clean `IScopedClientDispatcher` (`GetSendEndpointAsync`, `PublishAsync`, `PublishBatchAsync`), `OutgoingMessageDispatcher`, and `GrpcSendEndpoint` (promoted from nested class inside `ClientBus`).
   - Leaves public API surface (`AddServiceBrokerClient`, `IBus`, `IPublishEndpoint`, `ISendEndpointProvider`, `IRequestClient<T>`) untouched so `<EnablePackageValidation>true</EnablePackageValidation>` stays green.

---

## Sequential Wave Roadmap

| Order | Wave | Target Scope | Plan Document | Execution Mode |
|---|---|---|---|---|
| 1 | Wave 1 | `ServiceBroker.Net.Service` transaction triad, `IServiceBrokerTransport`, `ServiceBrokerSystemMessageHandler`, callers & test fakes | [`wave-1-service-transaction-transport.md`](./wave-1-service-transaction-transport.md) | Sequential (`Workspace: "inherit"`) |
| 2 | Wave 2 | `ServiceBroker.Net.Service/Persistence/` stores, `TopologyScriptGenerator` reply DDL, `Broker/` SQL removal & pure unit tests | [`wave-2-service-persistence-stores.md`](./wave-2-service-persistence-stores.md) | Sequential (`Workspace: "inherit"`) |
| 3 | Wave 3 | `ServiceBroker.Net.Client` `IScopedClientDispatcher`, `OutgoingMessageDispatcher`, `GrpcSendEndpoint`, `ClientBus`/wrappers & unit tests | [`wave-3-client-scoped-dispatcher.md`](./wave-3-client-scoped-dispatcher.md) | Sequential (`Workspace: "inherit"`) |
| 4 | Wave 4 | Full deterministic `.NET 10` gate (`verify-dotnet10.ps1`), cleanliness checks & parallel independent dual reviews | [`wave-4-verification-and-review.md`](./wave-4-verification-and-review.md) | Gate + Read-only parallel reviewers |

---

## Global Non-Negotiable Guardrails

Every subagent (`dotnet-implementer`, `dotnet-qa`, `dotnet-reviewer`, `dotnet-clean-reviewer`) MUST enforce these invariants:

1. **Toolchain, Layout & Naming:**
   - Confirm `dotnet --version` starts with `10.` (pinned via [`global.json`](../../../global.json)).
   - Respect [`Directory.Build.props`](../../../Directory.Build.props) and [`.editorconfig`](../../../.editorconfig): `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, `RCS1060` (one top-level type per file), `IDE0130`/`IDE0161` (file-scoped namespace matching folder structure), LF line endings (`end_of_line = lf`), XML docs on all `public` members (`GenerateDocumentationFile=true`), and top-of-type `PascalCase` `const`/`static readonly` fields.
   - `<EnablePackageValidation>true</EnablePackageValidation>` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client`: zero breaking public API changes.
2. **Architecture & Reflection Test Guards:**
   - [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs): `WITH CLEANUP` MUST remain exclusively inside `ServiceBrokerManagementService.cs` (and never appear in non-comment string literals anywhere else).
   - [`ServiceEngineMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs): reflects private fields `BrokerEngine._initialized` (L61) and `BrokerEngine._registeredEndpoints` (L71)—keep field names intact.
   - [`ServiceDuplicationAndConstantsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceDuplicationAndConstantsUnitTests.cs): directly calls `SqlQueueReceiveLoop.RunCoreAsync` (keep signature intact) and asserts `DeadLetterRouter(..., dialogPool: null)` throws `ArgumentNullException` (keep constructor guard intact).
   - Preserve `SqlServiceBrokerTransport.MaxReceiveBatchSize = 1_000`.

---

## Key Reference Documents

- Findings baseline: [`docs/todo3.md`](../../todo3.md)
- Solution architecture spec: [`docs/spec/03-architecture.md`](../../spec/03-architecture.md)
- C# 14 / .NET 10 coding standards: [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Deterministic quality gate script: [`.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1`](../../../../.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1)
