# Wave 1: `ServiceBroker.Net.Service` Core Broker Abstractions & DI Forwarding

- **Execution Order:** Wave 1 of 4 (runs **first**, before Wave 2).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Read [`README.md`](./README.md) and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Goal

Introduce `IDialogPool` (per `docs/spec/03-architecture.md` §5) alongside `ISubscriptionRegistry`, `IRequestCoordinator`, `ITopologyStateProvider`, and `IBrokerMessageDispatcher` under `src/ServiceBroker.Net.Service/Broker/`, promote `CachedDialogSlot` to a top-level type, switch core `Broker/` collaborators (`BrokerEngine`, `MulticastPublishEndpoint`, `DeadLetterRouter`) to depend on interfaces rather than concrete `DialogPoolManager`/`SubscriptionRegistry`, and wire forwarding singleton registrations in `ServiceBrokerServiceExtensions.cs`.

*(Removing the 7 Service-Locator pass-through properties from `BrokerEngine` and migrating the 8 remaining consumers + `SqlQueueReceiveLoop` happens cleanly in Wave 2 once all interfaces and DI forwarding exist.)*

---

## Part 1: New `Broker/` Types (One Top-Level Type per File)

All files live under `src/ServiceBroker.Net.Service/Broker/` with file-scoped `namespace ServiceBroker.Net.Service.Broker;`, LF line endings, and complete XML docs on all `public` types/members (preventing `CS0051` and `CS1591`):

1. **`CachedDialogSlot.cs`** (`public sealed class CachedDialogSlot`)
   - Promoted from nested `DialogPoolManager.CachedDialogSlot` so `IDialogPool` does not depend on concrete `DialogPoolManager`.

2. **`IDialogPool.cs`** (`public interface IDialogPool`)
   - `long RotationCount { get; }`
   - `long NewBrokerRecoveryCount { get; }`
   - `Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default);`
   - `int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null);`
   - `EndpointRoutingOptions? ResolveRoutingOptions(string? targetServiceOrEndpoint);`
   - `Task<CachedDialogSlot> AcquireSlotAsync(TopologyModel model, string targetServiceUri, int slotIndex, CancellationToken cancellationToken = default);`
   - `Task<CachedDialogSlot> AcquireSlotAsync(TopologyModel model, string targetServiceUri, int slotIndex, string? contractUri, CancellationToken cancellationToken = default);`
   - `Task<CachedDialogSlot> RecoverBrokenSlotAsync(TopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, CancellationToken cancellationToken = default);`
   - `Task<CachedDialogSlot> RecoverBrokenSlotAsync(TopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri, CancellationToken cancellationToken = default);`
   - `Task SendWithRecoveryAsync(TopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default);`
   - `Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default);`
   - *(Keep both 4-arg and 5-arg overloads of `AcquireSlotAsync` and `RecoverBrokenSlotAsync` so existing call sites stay source-compatible.)*

3. **`ISubscriptionRegistry.cs`** (`public interface ISubscriptionRegistry`)
   - `Task UpsertSubscriptionsAsync(string schemaName, string subscriberServiceUri, string endpointName, IEnumerable<string> subscribedMessageTypes, CancellationToken cancellationToken = default);`
   - `Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, CancellationToken cancellationToken = default);`
   - `void InvalidateCache();`
   - `Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default);`
   - `Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, CancellationToken cancellationToken = default);`

4. **`IRequestCoordinator.cs`** (`public interface IRequestCoordinator`)
   - `string? ReplyQueueName { get; }`
   - `string? ReplyServiceUri { get; }`
   - `bool IsDynamicReplyEndpoint { get; }`
   - `Task<BrokerRequestResult> SendRequestAsync(string? destinationEndpoint, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken = default);`
   - *(Keep `StartAsync`/`StopAsync` strictly on `IHostedService` for ISP.)*

5. **`ITopologyStateProvider.cs`** (`public interface ITopologyStateProvider`)
   - `string ServiceInstanceId { get; }`
   - `TopologyModel CurrentModel { get; }`
   - `Task InitializeAsync(CancellationToken cancellationToken = default);`
   - `Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default);`
   - `string ResolveTargetServiceUri(string endpointName);`

6. **`IBrokerMessageDispatcher.cs`** (`public interface IBrokerMessageDispatcher`)
   - `SendAsync`, `SendBatchAsync`, `SendOnTransactionAsync`, `PublishAsync`, `PublishBatchAsync`, and `PublishOnTransactionAsync` matching `BrokerEngine`'s exact public signatures.

---

## Part 2: Implement Interfaces & Update Core `Broker/` Collaborators

1. **`DialogPoolManager.cs`:** Implement `: IDialogPool, IDisposable`; remove nested `CachedDialogSlot`.
2. **`SubscriptionRegistry.cs`:** Implement `: ISubscriptionRegistry, IDisposable`; keep `internal static ResolveFromIndex` intact (`Phase6PubSubUnitTests.cs:49-58`).
3. **`ReplyEndpointManager.cs`:** Implement `: IRequestCoordinator, IHostedService, IDisposable`; keep `public const string RequestFaultMessageTypeUrn` (`Review3ServiceFixesUnitTests.cs:286`).
4. **`BrokerEngine.cs`:** Implement `: ITopologyStateProvider, IBrokerMessageDispatcher, IDisposable`; update constructor & field from `DialogPoolManager` to `IDialogPool` (update `BrokerEngine.DialogPool` property type temporarily or keep concrete forwarding until Wave 2 removes `DialogPool`—check `Phase12PerformanceTests.cs:475`, which reads `engine.DialogPool.RotationCount`, which works identically whether `DialogPool` is `IDialogPool` or `DialogPoolManager` until Wave 2 migrates it to `IDialogPool` from DI!).
5. **`MulticastPublishEndpoint.cs`:** Switch constructor dependencies from `SubscriptionRegistry` -> `ISubscriptionRegistry` and `DialogPoolManager` -> `IDialogPool`, and `DialogPoolManager.CachedDialogSlot` -> `CachedDialogSlot` (L113, L141, L155, L189).
6. **`DeadLetterRouter.cs`:** Switch constructor dependency from `DialogPoolManager` -> `IDialogPool` (keeping `ArgumentNullException.ThrowIfNull(dialogPool)`).
7. **`ServiceBrokerServiceExtensions.cs`:** Register each concrete singleton once and forward interfaces & `IHostedService` to the exact same singleton instance:
   - `DialogPoolManager` -> `IDialogPool`
   - `SubscriptionRegistry` -> `ISubscriptionRegistry`
   - `BrokerEngine` -> `ITopologyStateProvider`, `IBrokerMessageDispatcher`
   - `ReplyEndpointManager` -> `IRequestCoordinator`, `IHostedService`

---

## Part 3: Wave 1 Test Updates

- Update `DialogPoolManager.CachedDialogSlot` -> `CachedDialogSlot` across the 8 lines in `src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs` (`L71, 87, 97, 128, 153, 158, 168, 182`).

---

## Verification Gate (End of Wave 1)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (zero warnings)
4. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass)
