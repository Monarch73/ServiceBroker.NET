# Item #3 Remediation Plan: Broker Core Abstractions & Client Health Decoupling

> **Scope:** Remediate **Item #3** in [`docs/todo3.md`](../../todo3.md) (*Consolidated Clean Code & Clean Architecture Review*):
> - **Service Major #3:** Missing `IDialogPool` abstraction (prescribed by [`docs/spec/03-architecture.md`](../../spec/03-architecture.md) §5), direct coupling to concrete `DialogPoolManager`/`SubscriptionRegistry`/`ReplyEndpointManager`/`BrokerEngine`, and `BrokerEngine` acting as a Service Locator via 7 pass-through properties (`Options`, `ConnectionFactory`, `TransactionFactory`, `Transport`, `DialogPool`, `Subscriptions`, `MulticastPublish`).
> - **Client Major #3:** `ServiceBrokerClientHealthCheck` depending directly on concrete 797-line `ServiceBrokerClientHostedService` solely to call `GetEndpointStates()`, forcing concrete singleton DI registration of the background worker.

---

## Architectural & Execution Decisions

1. **Sequential `dotnet-implementer` Execution (`Workspace: "inherit"`):**
   - Execute all implementation waves **sequentially** (**Wave 1 → Wave 2 → Wave 3 → Wave 4**) so subagents never collide on shared files or tests.
2. **Service Major #3 (`public` interfaces in `Broker/` to avoid `CS0051`):**
   - Promote `DialogPoolManager.CachedDialogSlot` to top-level `Broker/CachedDialogSlot.cs` so `IDialogPool` does not reference its own concrete implementation.
   - Introduce 5 focused `public` interfaces under `src/ServiceBroker.Net.Service/Broker/`:
     - `IDialogPool` (implemented by `DialogPoolManager`)
     - `ISubscriptionRegistry` (implemented by `SubscriptionRegistry`)
     - `IRequestCoordinator` (implemented by `ReplyEndpointManager` — keeping `StartAsync`/`StopAsync` strictly on `IHostedService`)
     - `ITopologyStateProvider` (implemented by `BrokerEngine`)
     - `IBrokerMessageDispatcher` (implemented by `BrokerEngine` — ensures **zero** consumers depend on concrete `BrokerEngine` and keeps `EnforcePayloadSize` single-sourced)
   - Do **not** introduce speculative `IMulticastPublishEndpoint`, `IDeadLetterRouter`, or `IDelayedRetryScheduler`.
   - Register each concrete singleton **once** in [`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs) and forward its interface(s) and `IHostedService` to the **same singleton instance** (preventing duplicate reply queues or dialog pools and keeping white-box integration tests resolving concrete singletons intact).
   - Remove the 7 Service-Locator properties, 2 dead fields (`_transport`, `_subscriptionRegistry`), unused constructor parameters, and unused `InvalidateDialogHandleAsync` from `BrokerEngine`, while preserving `_initialized` and `_registeredEndpoints`.
3. **Client Major #3 (Option A — `IEndpointStreamStateProvider` + `EndpointStreamStateTracker`):**
   - Extract `internal interface IEndpointStreamStateProvider` and `internal sealed class EndpointStreamStateTracker` under `src/ServiceBroker.Net.Client/Runtime/` as the single source of truth (with atomic CAS `TryTransitionState`, removing duplicate `_state` from `EndpointStreamSession`).
   - Replace `services.AddSingleton<ServiceBrokerClientHostedService>()` + forwarding `AddHostedService` with `TryAddSingleton<EndpointStreamStateTracker>()`, `TryAddSingleton<IEndpointStreamStateProvider>(...)`, and `AddHostedService<ServiceBrokerClientHostedService>()`.
   - Keep `ServiceBrokerClientHealthCheck` and `ServiceBrokerClientHostedService` `internal` and keep `AddServiceBrokerClientHealthCheck` signature-identical so `<EnablePackageValidation>true</EnablePackageValidation>` passes with zero breaking public API changes.

---

## Sequential Wave Roadmap

| Order | Wave | Target Scope | Plan Document | Execution Mode |
|---|---|---|---|---|
| 1 | Wave 1 | `ServiceBroker.Net.Service/Broker/` core interfaces (`IDialogPool`, `ISubscriptionRegistry`, `IRequestCoordinator`, `ITopologyStateProvider`, `IBrokerMessageDispatcher`), `CachedDialogSlot`, and DI forwarding | [`wave-1-service-core-abstractions.md`](./wave-1-service-core-abstractions.md) | Sequential (`Workspace: "inherit"`) |
| 2 | Wave 2 | Remove `BrokerEngine` Service-Locator properties/dead fields, inject explicit dependencies across all 8 consumers & `SqlQueueReceiveLoop`, update 10 test files & add `ServiceBrokerAbstractionsUnitTests.cs` | [`wave-2-service-remove-service-locator.md`](./wave-2-service-remove-service-locator.md) | Sequential (`Workspace: "inherit"`) |
| 3 | Wave 3 | `ServiceBroker.Net.Client` `IEndpointStreamStateProvider` + `EndpointStreamStateTracker`, `ServiceBrokerClientHealthCheck` decoupling, DI cleanup & `ClientHealthCheckUnitTests.cs` | [`wave-3-client-health-state-provider.md`](./wave-3-client-health-state-provider.md) | Sequential (`Workspace: "inherit"`) |
| 4 | Wave 4 | Full deterministic `.NET 10` gate (`verify-dotnet10.ps1`), static cleanliness checks & parallel independent dual reviews | [`wave-4-verification-and-review.md`](./wave-4-verification-and-review.md) | Gate + Read-only parallel reviewers |

---

## Global Non-Negotiable Guardrails

Every subagent (`dotnet-implementer`, `dotnet-qa`, `dotnet-reviewer`, `dotnet-clean-reviewer`) MUST enforce these invariants:

1. **Toolchain, Layout & Naming:**
   - Confirm `dotnet --version` starts with `10.` (pinned via [`global.json`](../../../global.json)).
   - Respect [`Directory.Build.props`](../../../Directory.Build.props) and [`.editorconfig`](../../../.editorconfig): `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, `RCS1060` (one top-level type per file), `IDE0130`/`IDE0161` (file-scoped namespace matching folder structure), LF line endings (`end_of_line = lf`), top-of-type `PascalCase` `const`/`static readonly` fields, and complete XML docs on all `public` types/members (`GenerateDocumentationFile=true`).
   - `<EnablePackageValidation>true</EnablePackageValidation>` on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client`: zero breaking public API changes.
2. **Architecture, Reflection & Test Guards:**
   - [`ServiceEngineMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs): reflects private fields `BrokerEngine._initialized` (L66) and `BrokerEngine._registeredEndpoints` (L78)—keep both field names intact on `BrokerEngine`.
   - [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs): `WITH CLEANUP` MUST remain exclusively inside `ServiceBrokerManagementService.cs`.
   - [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs): enforces zero `SqlCommand`/`SqlConnection`/`SqlTransaction`/`TransactionScope`/`Sql*Store`/`SqlBroker*` in `Service/Broker/*.cs` (L524).
   - Keep `SubscriptionRegistry.ResolveFromIndex` as `internal static` (`Phase6PubSubUnitTests.cs:49-58`), `ReplyEndpointManager.RequestFaultMessageTypeUrn` as `public const string` (`Review3ServiceFixesUnitTests.cs:286`), and `DeadLetterRouter(null!)` throwing `ArgumentNullException`.
   - Update the manual Kestrel DI container in [`Review3ServiceFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review3ServiceFixesUnitTests.cs) (L303–309) when switching `BrokerGrpcService` to the new interfaces in Wave 2.

---

## Key Reference Documents

- Findings baseline: [`docs/todo3.md`](../../todo3.md)
- Solution architecture spec: [`docs/spec/03-architecture.md`](../../spec/03-architecture.md)
- C# 14 / .NET 10 coding standards: [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- Deterministic quality gate script: [`.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1`](../../../../.agents/skills/dotnet10-orchestrator/scripts/verify-dotnet10.ps1)
