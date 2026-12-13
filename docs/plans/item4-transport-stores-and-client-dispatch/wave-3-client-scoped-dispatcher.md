# Wave 3: `ServiceBroker.Net.Client` Scoped Dispatcher & Downcast Removal

- **Execution Order:** Wave 3 of 4 (runs **sequentially after Wave 2**, before Wave 4).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Waves 1 and 2 must be green. Read [`README.md`](./README.md) and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Goal & Package Validation Guarantee

Eliminate the LSP/DIP violation caused by `bus is ClientBus` downcasting inside `ScopedPublishEndpoint` (3 sites) and `ScopedSendEndpointProvider` (1 site), so decorating or replacing `IBus` in DI never silently breaks ambient DI scope propagation for scoped `ISendFilter` / `IPublishFilter` dependencies.

All touched runtime types (`ClientBus`, `ScopedPublishEndpoint`, `ScopedSendEndpointProvider`, `IScopedClientDispatcher`, `OutgoingMessageDispatcher`, `GrpcSendEndpoint`) are **`internal`**, and `ServiceBrokerClientServiceCollectionExtensions.AddServiceBrokerClient` remains signature-identical, so `<EnablePackageValidation>true</EnablePackageValidation>` passes with zero public API changes.

*(Do NOT expand scope into `ScopedRequestClient<TRequest>`, which is tracked separately under Client Minor #3 and already has zero `IBus` downcasting.)*

---

## Part 1: New `Runtime/` Dispatcher Types (One Top-Level Type per File)

All files live under `src/ServiceBroker.Net.Client/Runtime/` with file-scoped `namespace ServiceBroker.Net.Client.Runtime;`:

1. **`IScopedClientDispatcher.cs`** (`internal interface`)
   - Keep strictly ISP-clean (send & publish only—no `CreateRequestClient`):
     - `ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, IServiceProvider? activeScopeProvider = null, CancellationToken cancellationToken = default);`
     - `Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>>? configure = null, IServiceProvider? activeScopeProvider = null, CancellationToken cancellationToken = default) where TMessage : class;`
     - `Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, IServiceProvider? activeScopeProvider = null, CancellationToken cancellationToken = default) where TMessage : class;`

2. **`OutgoingMessageDispatcher.cs`** (`internal sealed class : IScopedClientDispatcher`)
   - Extracts `CreateSendEndpoint`, `PublishInternalAsync`, and `PublishBatchInternalAsync` from `ClientBus.cs` (`L88-133, L150-183`), delegating to `OutgoingMessagePipeline`.
   - Preserves `ArgumentException.ThrowIfNullOrWhiteSpace(endpointName)` and `ArgumentNullException.ThrowIfNull(message)`.

3. **`GrpcSendEndpoint.cs`** (`internal sealed class : ISendEndpoint`)
   - Promoted from the nested `ClientBus.GrpcSendEndpoint` class (`ClientBus.cs:185-267`) into its own top-level file.

---

## Part 2: Refactor `ClientBus`, Scoped Wrappers & DI Registration

1. **`src/ServiceBroker.Net.Client/Runtime/ClientBus.cs`**
   - Remove `GetSendEndpointForScopeAsync`, `PublishForScopeAsync`, `PublishBatchForScopeAsync`, `CreateSendEndpoint`, `PublishInternalAsync`, `PublishBatchInternalAsync`, and nested `GrpcSendEndpoint`.
   - Inject `IScopedClientDispatcher` and delegate `GetSendEndpointAsync`, `PublishAsync` (both overloads, preserving `ArgumentNullException.ThrowIfNull(configure)` on the configure overload), and `PublishBatchAsync` with `activeScopeProvider: null`.
   - Keep `CreateRequestClient<TRequest>` intact.

2. **`src/ServiceBroker.Net.Client/Runtime/ScopedPublishEndpoint.cs`**
   - Replace `IBus bus` with `IScopedClientDispatcher dispatcher`.
   - Remove all three `bus is ClientBus` downcasts (`L22-24, L36-38, L48-50`).
   - Preserve `accessor.Current` fast path inside consumer scopes and `ArgumentNullException.ThrowIfNull(configure)` (`L29`).

3. **`src/ServiceBroker.Net.Client/Runtime/ScopedSendEndpointProvider.cs`**
   - Replace `IBus bus` with `IScopedClientDispatcher dispatcher`.
   - Remove the `bus is ClientBus` downcast (`L21-23`).
   - Preserve `accessor.Current` fast path inside consumer scopes.

4. **`src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs`**
   - Register `services.TryAddSingleton<IScopedClientDispatcher, OutgoingMessageDispatcher>();` before `services.AddSingleton<IBus, ClientBus>();` (lines 89–93).
   - Confirm lifetime safety under `ValidateScopes = true, ValidateOnBuild = true`.

5. **`src/ServiceBroker.Net.Client/Runtime/OutgoingMessagePipeline.cs`**
   - Update XML doc comment on line 15 to reference `OutgoingMessageDispatcher` instead of `ClientBus`.

---

## Part 3: New Regression Unit Tests

Create **`src/ServiceBroker.Net.Tests/Unit/ClientScopedDispatcherUnitTests.cs`**:
1. **Decorated `IBus` preserves scoped `IPublishEndpoint` and `ISendEndpointProvider` ambient DI scope:**
   - Register `AddServiceBrokerClient(...)` with scoped `ScopedTenantState`, scoped `ISendFilter`/`IPublishFilter`, and a recording `IBrokerGrpcTransport`.
   - Replace/wrap `IBus` in `IServiceCollection` with a custom `DecoratingBus(IBus inner)` (simulating Scrutor `Decorate<IBus, ...>()`), building the `ServiceProvider` with `ValidateScopes = true, ValidateOnBuild = true`.
   - Verify root `IBus` calls invoke the decorator with a fresh scope, while inside an `AsyncServiceScope` all four scoped paths (`ISendEndpointProvider` -> `SendAsync` & `SendBatchAsync`, `IPublishEndpoint.PublishAsync` both overloads, `IPublishEndpoint.PublishBatchAsync`) resolve the active scope's `ScopedTenantState` and propagate tenant headers onto every emitted envelope.
2. **Direct unit tests of `ScopedPublishEndpoint` and `ScopedSendEndpointProvider` with a fake `IScopedClientDispatcher`:**
   - Verify `scopedProvider` is forwarded when `ConsumeContextAccessor.Current is null`.
   - Verify `ConsumeContextAccessor.Current` fast path bypasses `IScopedClientDispatcher` completely.
   - Verify `ArgumentNullException` when `configure` is `null` on `PublishAsync(msg, null!)`.
3. **Architecture/reflection check:**
   - Verify neither `ScopedPublishEndpoint` nor `ScopedSendEndpointProvider` holds any constructor parameter or field of type `IBus` or `ClientBus`, and `ClientBus` declares no `*ForScopeAsync` methods.

---

## Verification Gate (End of Wave 3)

1. `dotnet format --verify-no-changes`
2. `dotnet build --no-restore` (zero warnings, `<EnablePackageValidation>true</EnablePackageValidation>` passes)
3. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass, including `ClientScopedDispatcherUnitTests` and `Review3ClientAndAbstractionsTests`)
