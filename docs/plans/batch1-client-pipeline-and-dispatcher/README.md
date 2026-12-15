# Batch 1 Execution Plan: Outgoing Pipeline, Request Factory & Message Dispatcher Refactoring

- **Source Findings:**
  - [`docs/todo4.md`](../../todo4.md) — `ServiceBroker.Net.Client` **Major #1** (`OutgoingMessagePipeline` parameter/constructor bloat & `ClientRequestClient` creation duplication) and **Major #3** (`MessageDispatcher.ExecuteAttemptWithRetriesAsync` decomposition & settlement factory consolidation)
  - Coupled Minors included in scope: **Minor #6** (`DeliverySettlementRequest` static factories) and **Minor #9** (`GrpcSendEndpoint` → `BrokerSendEndpoint` rename, `MatchesMessageType` extraction, constructor & dispatch null guards)
- **Architecture Spec Reference:** [`docs/spec/03-architecture.md`](../../spec/03-architecture.md) §2.2, §4
- **C# 14 / .NET 10 Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Line Endings & Style:** All `.cs` and `.md` files MUST use LF (`\n`, zero CRLF), single file-scoped namespace matching folder (`IDE0130` / `IDE0161`), one top-level type per file (`RCS1060`), and `PascalCase` `const` / `static readonly` fields at the top of each type definition.

---

## Execution Rules

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1 and 2 MUST run **sequentially** via `dotnet-implementer` in `Workspace: "inherit"` so Wave 2 builds cleanly on Wave 1's verified baseline without workspace conflicts.
2. **Wave-Level Gate:** Run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`TreatWarningsAsErrors=true`), `dotnet pack --no-build` on `ServiceBroker.Net.Abstractions` & `ServiceBroker.Net.Client` (deleting `obj/pack-check`), and `dotnet test --no-build --filter "TestCategory=Unit"` after each implementation wave (plus `Perf01MicroBenchmarkSerializationHashingAndDispatchOverhead` after Wave 2).
3. **Final Gate & Parallel Dual Review (Wave 3):** Run static cleanliness checks + full deterministic suite (plain `dotnet restore` with `NuGetAudit` enabled, format, build, pack, and full `dotnet test --no-build --verbosity normal` covering Unit, SQL Integration, Performance `Perf01`–`Perf07`, and Containerized E2E `E2E01`–`E2E05`), followed by parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`).
4. **Zero-Trace Agent Hygiene:** Do NOT run `git commit` automatically, and never stage, commit, or add to `.gitignore` any of `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

---

## Wave Breakdown

| Wave | Plan Document | Subagent | Primary Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-client-outgoing-pipeline-and-request-factory.md`](./wave-1-client-outgoing-pipeline-and-request-factory.md) | `dotnet-implementer` (sequential) | Client Major #1 + Minor #9 partial: convert [`OutgoingMessagePipeline.cs`](../../../src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs) to an injectable singleton service with `OutgoingDispatchSpec` & `PreparedOutgoingMessage`; extract `RequestClientFactory` & `MessageEnvelopeMatcher`; rename `GrpcSendEndpoint` → `BrokerSendEndpoint`; eliminate `rawResponse` capture in [`ClientRequestClient.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs); update direct `ClientConsumeContext<T>` test calls and add Wave 1 unit tests in `ClientPipelineAndDispatcherRefactorUnitTests.cs`. | Format + Build + Pack + Unit tests |
| **Wave 2** | [`wave-2-client-dispatcher-and-settlement-factory.md`](./wave-2-client-dispatcher-and-settlement-factory.md) | `dotnet-implementer` (sequential) | Client Major #3 + Minor #6 + Minor #9 remainder: add static factories on [`DeliverySettlementRequest.cs`](../../../src/ServiceBroker.Net.Client/Transport/DeliverySettlementRequest.cs); evolve [`DeliveryFailureSettlementFactory.cs`](../../../src/ServiceBroker.Net.Client/Runtime/DeliveryFailureSettlementFactory.cs) → `DeliverySettlementFactory.cs`; decompose `MessageDispatcher.ExecuteAttemptWithRetriesAsync` into shallow `ValueTask`-based helpers with `ArgumentNullException.ThrowIfNull` guards; update `ClientDispatcherAndBufferUnitTests.cs` and expand `ClientPipelineAndDispatcherRefactorUnitTests.cs`. | Format + Build + Pack + Unit tests + `Perf01` benchmark |
| **Wave 3** | [`wave-3-verification-and-review.md`](./wave-3-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | Static cleanliness assertions, LF verification, full `.NET 10` test suite (Unit + SQL Integration + `Perf01`–`Perf07` + `E2E01`–`E2E05`), parallel read-only dual review + up to 3 sequential fix rounds. | Full `380+` test suite + Dual `PASS` |

---

## Preserved Public API, DI, Performance & Concurrency Invariants

1. **Zero Public API Breaks (`<EnablePackageValidation>true</EnablePackageValidation>`):**
   - `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` expose no `Runtime/` or `Transport/` types publicly. Keep all new and refactored runtime/transport types `internal` (accessible to tests via `InternalsVisibleTo("ServiceBroker.Net.Tests")`). Do NOT modify public interfaces (`IBus`, `ISendEndpoint`, `ISendEndpointProvider`, `IPublishEndpoint`, `IRequestClient<TRequest>`, `ISendFilter`, `IPublishFilter`, `IConsumeFilter`).
2. **DI, Scrutor Decoration & Anti-Downcast Invariants (`ClientScopedDispatcherUnitTests.cs`):**
   - `ClientBus` MUST remain registered with its concrete `ImplementationType` via `services.AddSingleton<IBus, ClientBus>()` (not a factory delegate) so Scrutor-style `ActivatorUtilities.CreateInstance(sp, descriptor.ImplementationType!)` decoration succeeds.
   - `IScopedClientDispatcher` MUST NOT declare `CreateRequestClient`; `ScopedPublishEndpoint` and `ScopedSendEndpointProvider` MUST NOT reference `IBus` or `ClientBus`; `ClientBus` MUST NOT declare `*ForScopeAsync` methods.
   - Singletons accepting `TimeProvider` MUST use optional `TimeProvider? timeProvider = null` (`?? TimeProvider.System`) because `AddServiceBrokerClient` does not register `TimeProvider` directly.
3. **Hot-Path Allocation & Latency Invariants (`Perf01`–`Perf07`):**
   - `Perf01MicroBenchmarkSerializationHashingAndDispatchOverhead`: `< 0.5 ms/op` across all filter counts; **`< 8,192 B/op`** for `filterCount <= 2` and **`< 10,240 B/op`** for `filterCount == 5`.
   - `OutgoingDispatchSpec` and `PreparedOutgoingMessage` MUST be **`internal readonly record struct`** value types (zero heap allocation on dispatch calls).
   - `ClientConsumeContext<TMessage>` drops 4 reference fields (`_config`, `_registry`, `_serializer`, `_timeProvider`) in favor of `_pipeline` (net **-24 bytes** per dispatched delivery).
   - `MessageDispatcher.DispatchAsync` MUST stay **non-async**, and `MessageDispatcher.ExecuteSingleAttemptAsync` MUST return **`async ValueTask<DeliverySettlementRequest>`** (NOT `async Task<DeliverySettlementRequest>`) so synchronous completions allocate zero extra task/state-machine objects.
   - Single-consumer dispatch path in `MessageDispatcher` MUST remain non-async (zero extra state-machine overhead).
4. **Tracing, Metrics, Logging & Cancellation Semantics:**
   - Single outgoing calls start Producer `Activity` **inside** the filter terminal (so short-circuited filters emit zero `Activity` and zero metrics); `RespondAsync` passes `startProduceActivity: false` and emits zero Producer `Activity`; batch calls defer scope entry, type registration, and `Activity` start until the first enumerated item (empty batches emit zero `Activity`, scope, transport calls, and `object` registrations).
   - Cancellation catches in `MessageDispatcher` MUST remain filtered by `when (cancellationToken.IsCancellationRequested)` so consumer-internal `OperationCanceledException` routes through retry / NACK settlement rather than aborting delivery.
   - Preserve `[LoggerMessage]` EventIds (`2001` `"ImmediateRetryScheduled"`, `2010`, `2011` `"MessageExpiredDiscarded"`), log levels (`Warning`), and metrics/Activity tags (`ServiceBrokerRetryAttempt`, `ServiceBrokerDlqReason`, `RecordMessageReceived`, `RecordMessageConsumed`, `RecordMessageRetried`).
5. **Test Record Constructor Compatibility:**
   - Keep `DeliverySettlementRequest`'s existing 13-parameter `internal` positional constructor intact alongside the new static factory methods (`Ack`, `Discard`, `DelayedRedelivery`, `DeadLetter`, `RequestFault`) so `ClientTransportAndConfiguratorSplitUnitTests` can continue exercising every `ClientNackAction` wire value including `ClientNackAction.Unspecified`.
