# Wave 2: `ServiceBroker.Net.Service` Persistence Stores & `Broker/` SQL/DDL Removal

- **Execution Order:** Wave 2 of 4 (runs **sequentially after Wave 1**, before Wave 3).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Wave 1 must be green. Read [`README.md`](./README.md) and [`wave-1-service-transaction-transport.md`](./wave-1-service-transaction-transport.md).

---

## Goal

Eliminate ALL remaining raw `SqlCommand` (16 sites), `SqlConnection`, `SqlTransaction`, `TransactionScope(TransactionScopeOption.Suppress)` (11 sites), and inline `CREATE/DROP QUEUE/SERVICE` DDL from `src/ServiceBroker.Net.Service/Broker/` by introducing 4 focused persistence stores under `src/ServiceBroker.Net.Service/Persistence/` and moving dynamic reply DDL generation into `TopologyScriptGenerator`.

---

## Part 1: Move Dynamic Reply DDL to `Topology/TopologyScriptGenerator.cs`

Add static/shared DDL generation methods on `TopologyScriptGenerator` (reusing `SqlIdentifierValidator` and `EscapeSqlStringLiteral`):
- `GenerateDynamicReplyCreateStatements(string schemaName, string queueName, string serviceUri, string contractUri)` — returns the `CREATE QUEUE` and `CREATE SERVICE` statements currently embedded in `ReplyEndpointManager.cs:377-391`.
- `GenerateDynamicReplyDropStatement(string schemaName, string queueName, string serviceUri)` — returns the guarded `IF EXISTS ... DROP SERVICE / DROP QUEUE` script currently embedded in `ReplyEndpointManager.cs:416-424`.

---

## Part 2: New `Persistence/` Layer (One Top-Level Type per File)

All files live under `src/ServiceBroker.Net.Service/Persistence/` with file-scoped `namespace ServiceBroker.Net.Service.Persistence;` and XML docs on all `public` types/members:

1. **Dialog Pool Store (`PersistedDialogSlot.cs`, `IDialogPoolStore.cs`, `SqlDialogPoolStore.cs`):**
   - `PersistedDialogSlot` (`public sealed record`) carrying `ConversationHandle`, `CreatedAtUtc`, `ExpiresAtUtc`, `MessageCount`.
   - `IDialogPoolStore` (`public interface`) + `SqlDialogPoolStore` (`internal sealed class`):
     - `DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default)` *(caller active tx, `DialogPoolManager:314-319`)*
     - `TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default)` *(`WITH (UPDLOCK, HOLDLOCK)`, runs inside autonomous tx, `DialogPoolManager:350-375`)*
     - `UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, int activeState, CancellationToken cancellationToken = default)` *(runs on **same** autonomous tx as `TryReadActiveSlotForUpdateAsync`, `BeginDialogAsync`, and old-dialog `EndConversationAsync` so slot locking and rotation remain strictly atomic, `DialogPoolManager:407-438`)*
     - `DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default)` *(autonomous tx, `DialogPoolManager:493-507`)*
     - `DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default)` *(autonomous tx, `DialogPoolManager:535-558`)*
     - `GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default)` *(autonomous, `DialogPoolManager:566-574`)*
     - `GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default)` *(autonomous, queries `sys.conversation_endpoints` for `'SO'`, `'CO'`; catches `SqlException` gracefully when `VIEW DATABASE STATE` is denied and returns empty set, `MulticastPublishEndpoint:198-227`)*

2. **Subscription Store (`ISubscriptionStore.cs`, `SqlSubscriptionStore.cs`):**
   - `ISubscriptionStore` (`public interface`) + `SqlSubscriptionStore` (`internal sealed class`):
     - `UpsertSubscriptionsAsync(string schemaName, string endpointName, string subscriberService, IReadOnlyList<string> messageTypes, DateTime nowUtc, CancellationToken cancellationToken = default)` *(autonomous tx, `SubscriptionRegistry:78-112`)*
     - `ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default)` *(`SubscriptionRegistry:159-176`)*
     - `DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, CancellationToken cancellationToken = default)` *(autonomous, `SubscriptionRegistry:196-210`)*
     - `LoadSubscriptionIndexAsync(string schemaName, CancellationToken cancellationToken = default)` *(autonomous, returns `(string MessageType, string SubscriberService)` pairs, `SubscriptionRegistry:277-298`)*

3. **Delayed Retry Store (`DelayedRetryEntry.cs`, `IDelayedRetryStore.cs`, `SqlDelayedRetryStore.cs`):**
   - `DelayedRetryEntry` (`public sealed record`) with `(string TargetService, string? PartitionKey, ReadOnlyMemory<byte> EnvelopeBody)`.
   - `IDelayedRetryStore` (`public interface`) + `SqlDelayedRetryStore` (`internal sealed class`):
     - `InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default)` *(`DelayedRetryScheduler:109-127`)*
     - `DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default)` *(`DELETE ... OUTPUT DELETED...`, `DelayedRetryWorker:122-139`)*

4. **Dynamic Reply Topology Store (`IDynamicReplyTopologyStore.cs`, `SqlDynamicReplyTopologyStore.cs`):**
   - `IDynamicReplyTopologyStore` (`public interface`) + `SqlDynamicReplyTopologyStore` (`internal sealed class`):
     - `CreateDynamicReplyEndpointAsync(string schemaName, string queueName, string serviceUri, string contractUri, CancellationToken cancellationToken = default)` *(autonomous tx, executes `TopologyScriptGenerator.GenerateDynamicReplyCreateStatements(...)`, `ReplyEndpointManager:369-391`)*
     - `TryDropDynamicReplyEndpointAsync(string schemaName, string queueName, string serviceUri, CancellationToken cancellationToken = default)` *(autonomous best-effort, executes `TopologyScriptGenerator.GenerateDynamicReplyDropStatement(...)`, `ReplyEndpointManager:411-424`)*

---

## Part 3: Refactor `Broker/` Consumers, DI Wiring & Test Constructions

1. **Refactor `Broker/` classes to depend strictly on store interfaces + `IBrokerTransactionFactory` + `IServiceBrokerTransport`:**
   - `DialogPoolManager`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, `DelayedRetryScheduler`, `DelayedRetryWorker`, `ReplyEndpointManager` (including `SafeEndDialogAutonomouslyAsync` using `IBrokerTransactionFactory.BeginAutonomousTransactionAsync` + `_transport.EndConversationAsync`).
   - Remove all `SqlBrokerTransactionContext` unwrapping, `SqlCommand`, `SqlConnection`, `SqlTransaction`, `TransactionScope`, and inline DDL from `Broker/`!
   - **Strict Verification Check:** `src/ServiceBroker.Net.Service/Broker/*.cs` MUST contain **zero** occurrences of `SqlCommand`, `SqlConnection`, `SqlTransaction`, `TransactionScope`, `CREATE QUEUE`, `DROP QUEUE`, or concrete `Sql*Store` / `SqlBrokerTransaction*` types.
   - *(If `SqlException` error-code catches remain in `Broker/`, route transient checks cleanly via `SqlTransientErrorDetector` or preserve minimal `SqlException` `when` filters as needed—avoid referencing `SqlConnection`/`SqlTransaction`/`SqlCommand`.)*

2. **Register stores in `ServiceBrokerServiceExtensions.cs`:**
   - Register `IDialogPoolStore`, `ISubscriptionStore`, `IDelayedRetryStore`, and `IDynamicReplyTopologyStore` as singletons and wire them into `DialogPoolManager`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, `DelayedRetryScheduler`, `DelayedRetryWorker`, and `ReplyEndpointManager`.

3. **Update Direct Test Constructions (NO DIP-leaking concrete `Sql*` defaults in `Broker/` constructors):**
   - Update the 6 test files that construct `Broker/` services directly without DI (add a tiny internal test helper in `ServiceBroker.Net.Tests` if convenient to build real SQL-backed or fake stores):
     - `Integration/Review3ServiceFixesIntegrationTests.cs` (L274–290, 511, 552–568, 685, 723–737, 780, 801)
     - `Unit/Phase10ObservabilityUnitTests.cs` (L329–336)
     - `Unit/Phase11ManagementAndTestBenchUnitTests.cs` (L250–257)
     - `Unit/Phase12ProductionReadinessUnitTests.cs` (L140)
     - `Unit/Review3ServiceFixesUnitTests.cs` (L222–245)
     - `Unit/ServiceEngineMajorUnitTests.cs` (L47–49, 176–189)
   - Keep `DeadLetterRouter(..., dialogPool: null)` throwing `ArgumentNullException` (`ServiceDuplicationAndConstantsUnitTests.cs:392`) and keep `BrokerEngine._initialized` and `_registeredEndpoints` field names intact.

---

## Part 4: New Pure In-Memory Unit Tests

Create **`src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs`** (zero SQL Server required, mocking `IBrokerTransactionFactory`, `IBrokerTransactionContext`, `IDialogPoolStore`, `ISubscriptionStore`, `IDelayedRetryStore`, and `IDynamicReplyTopologyStore`):
1. `DialogPoolManager`: slot creation, rotation, `NEW_BROKER` purge, and single autonomous transaction commit/rollback atomicity.
2. `SubscriptionRegistry`: TTL cache hit/refresh, upsert cache invalidation, and delete cache invalidation.
3. `DelayedRetryScheduler` & `DelayedRetryWorker`: `BeginDialog -> InsertAsync -> BeginConversationTimer` and `DeleteAndReturnAsync -> Send -> EndConversation`.
4. `TopologyScriptGenerator`: dynamic reply `CREATE QUEUE` / `CREATE SERVICE` and `DROP SERVICE` / `DROP QUEUE` DDL output and identifier escaping.
5. `Broker/` cleanliness guard: assert no file under `src/ServiceBroker.Net.Service/Broker/` references `SqlCommand`, `SqlConnection`, `SqlTransaction`, or `TransactionScope`!

---

## Verification Gate (End of Wave 2)

1. `dotnet format --verify-no-changes`
2. `dotnet build --no-restore` (zero warnings)
3. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass, including `ServiceTransportAndStoresUnitTests`)
