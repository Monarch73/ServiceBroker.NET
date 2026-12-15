# Wave 1: Break Circular Internal Namespace Dependencies & Centralize Service Defaults

- **Execution Order:** Wave 1 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Service` **Major #1** (circular internal namespace dependencies across `Configuration`, `Topology`, `Infrastructure`, `Broker`, and `Transport`), **Major #4** (`ConnectionPoolGuard` SRP & single startup invocation), and **Minor #5** (duplicate `DefaultPoisonRollbackThreshold`, hardcoded `N'%\_dlq'`).
- **Prerequisites:** Read [`README.md`](./README.md) and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Centralize Defaults & Sever Upward Edges Out of `Configuration/`

1. **[`ServiceBrokerServiceDefaults.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs):**
   - Add public/internal `const` defaults alongside `DefaultPoisonRollbackThreshold = 3`:
     - `DefaultSchemaName = "sb"`
     - `DefaultServicePrefix = "//servicebroker.net"`
     - `DefaultBrokerServiceName = "broker"`
     - `MaxReceiveBatchSize = 1_000`
     - `MinPoisonRollbackThreshold = 1`
     - `MaxPoisonRollbackThreshold = 4`
2. **[`SqlServerTransportOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs#L2-L21) & [`TopologyOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/TopologyOptions.cs#L1-L23):**
   - Remove `using ServiceBroker.Net.Service.Topology;` from both files.
   - Reference `ServiceBrokerServiceDefaults.DefaultSchemaName`, `ServiceBrokerServiceDefaults.DefaultServicePrefix`, and `ServiceBrokerServiceDefaults.DefaultBrokerServiceName`.
3. **[`TopologyModel.cs`](../../../src/ServiceBroker.Net.Service/Topology/TopologyModel.cs):**
   - Forward `DefaultSchemaName`, `DefaultServicePrefix`, and `DefaultBrokerServiceName` to `ServiceBrokerServiceDefaults.*`.
4. **[`SqlServiceBrokerTransport.cs`](../../../src/ServiceBroker.Net.Service/Transport/SqlServiceBrokerTransport.cs):**
   - Add `using ServiceBroker.Net.Service.Configuration;` (`Transport -> Configuration` downward edge).
   - Forward `public const int MaxReceiveBatchSize = ServiceBrokerServiceDefaults.MaxReceiveBatchSize;`.
5. **[`PoisonMessageGuard.cs`](../../../src/ServiceBroker.Net.Service/Broker/PoisonMessageGuard.cs#L13-L19):**
   - Add `using ServiceBroker.Net.Service.Configuration;` (`Broker -> Configuration` downward edge).
   - Forward `MinRollbackThreshold`, `DefaultRollbackThreshold`, and `MaxRollbackThreshold` to `ServiceBrokerServiceDefaults.MinPoisonRollbackThreshold`, `DefaultPoisonRollbackThreshold`, and `MaxPoisonRollbackThreshold` (eliminates **Minor #5** duplicate constant).

---

## Step 2: Enforce SRP on `ConnectionPoolGuard` & Consolidate Validation in `SqlServerTransportOptionsValidator`

1. **[`ConnectionPoolGuard.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/ConnectionPoolGuard.cs):**
   - Remove `using ServiceBroker.Net.Service.Configuration;` (`Infrastructure` becomes Layer 0 leaf with zero internal namespace dependencies).
   - Remove the 6 non-pool option bounds checks (`DialogPoolSize`, `MaxDialogAge`, `MaxMessagesPerDialog`, `SubscriptionCacheTtl`, `MaxMulticastBatchSize`).
   - Narrow signature to:
     ```csharp
     public static void Validate(string? connectionString, int maxTotalSqlReceiveWorkers, ILogger? logger = null)
     ```
   - Retain `maxTotalSqlReceiveWorkers < 1` guard, `SqlConnectionStringBuilder` validation, password redaction (`SensitiveDataRedactor.ScrubSecrets`), MARS rejection, `Max Pool Size` starvation check, and EventId `1004` (`LogHighPoolUtilization`) warning when `maxTotalSqlReceiveWorkers > maxPoolSize * 0.7`.
2. **[`SqlServerTransportOptionsValidator.cs`](../../../src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptionsValidator.cs):**
   - Remove `using ServiceBroker.Net.Service.Broker;` and `using ServiceBroker.Net.Service.Transport;`.
   - Update all constant checks to use `ServiceBrokerServiceDefaults` (`MaxReceiveBatchSize`, `MinPoisonRollbackThreshold`, `MaxPoisonRollbackThreshold`, `MinDialogPoolSize`, `MaxDialogPoolSize`, `MinMulticastBatchSize`, `MaxMulticastBatchSize`).
   - Validate the moved non-pool option bounds (`DialogPoolSize`, `MaxDialogAge`, `MaxMessagesPerDialog`, `MaxTotalSqlReceiveWorkers`, `SubscriptionCacheTtl`, `MaxMulticastBatchSize`) with the exact same error messages previously in `ConnectionPoolGuard`.
   - Accept optional `ILogger<SqlServerTransportOptionsValidator>? logger = null` (with an `Interlocked.Exchange(ref _poolWarningLogged, 1) == 0` guard or clean forwarding) and call `ConnectionPoolGuard.Validate(options.ConnectionString, options.MaxTotalSqlReceiveWorkers, effectiveLogger)` once during startup option validation!
3. **[`BrokerEngine.cs`](../../../src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs#L92):**
   - Remove the redundant second `ConnectionPoolGuard.Validate(_options, _logger);` call inside `InitializeAsync` (now validated once with `ILogger` at startup via `SqlServerTransportOptionsValidator` + `.ValidateOnStart()`).

---

## Step 3: Move `SqlBrokerCatalogReader` from `Infrastructure/` → `Persistence/`

1. Create `src/ServiceBroker.Net.Service/Persistence/SqlBrokerCatalogReader.cs` and delete [`src/ServiceBroker.Net.Service/Infrastructure/SqlBrokerCatalogReader.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/SqlBrokerCatalogReader.cs):
   - Change file-scoped namespace to `namespace ServiceBroker.Net.Service.Persistence;`.
   - Add `using ServiceBroker.Net.Service.Infrastructure;`.
   - Keep `using ServiceBroker.Net.Service.Topology;` (`Persistence -> Topology` downward edge — breaks the `Infrastructure ↔ Topology` cycle cleanly).
   - **Fix Minor #5 literal:** Replace hardcoded `AND q.name LIKE N'%\_dlq' ESCAPE N'\';` (`L67`) with a `DeadLetterQueueLikePattern` derived from `TopologyModel.DeadLetterQueueSuffix` (escaping LIKE metacharacters `_` as `\_`), kept as `const` / `static readonly` at the top of the type.
2. Add `using ServiceBroker.Net.Service.Persistence;` to:
   - [`ServiceBrokerHealthCheck.cs`](../../../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs)
   - [`PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs)

---

## Step 4: Tests, Permanent Namespace Guards & Wave 1 Verification Gate

1. **Update moved non-pool validation tests:**
   - [`Phase5ConcurrencyAndResiliencyUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase5ConcurrencyAndResiliencyUnitTests.cs#L79-L135): update `ConnectionPoolGuardEnforcesPoolStarvationMarsWarningAndPasswordRedaction` MARS/starvation/warning assertions (`L89, L100, L111, L121`) to call `ConnectionPoolGuard.Validate(connStr, maxWorkers, logger)`, and update `L125–134` (`DialogPoolSize`, `MaxDialogAge`, `MaxMessagesPerDialog`, `MaxTotalSqlReceiveWorkers`) to assert via `SqlServerTransportOptionsValidator`.
   - [`Phase6PubSubUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase6PubSubUnitTests.cs#L62-L79): update `ConnectionPoolGuardValidatesPhase6PubSubOptions` (`SubscriptionCacheTtl`, `MaxMulticastBatchSize`) to validate via `SqlServerTransportOptionsValidator` (preserve exact failure/success assertions).
2. **Add permanent namespace DAG guards to [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs):**
   - `ServiceInternalNamespacesHaveZeroCircularDependencies`: scans every non-`bin`/non-`obj` `.cs` file in `src/ServiceBroker.Net.Service/` (stripping comments/strings via existing `StripCommentsAndStrings`), extracts file-scoped namespace plus all `using [static]` and fully-qualified `ServiceBroker.Net.Service.*` dependencies, runs 3-color DFS cycle detection across the directed graph, and fails with the exact cycle path if any cycle exists.
   - `ServiceInternalNamespacesRespectLayeredDependencyRules`: enforces the exact allowed-dependency matrix per `README.md` (failing immediately if any upward edge, edge-adapter sibling dependency, or undeclared namespace appears).
3. **Create `src/ServiceBroker.Net.Tests/Unit/ServiceBoundariesAndSqlDecouplingUnitTests.cs`** with Wave 1 tests:
   - Verify `SqlServerTransportOptionsValidator` emits the `ConnectionPoolGuard` high-pool-utilization warning (`EventId 1004`) via `ILogger<SqlServerTransportOptionsValidator>` and verifies forwarding consistency of `TopologyModel`, `SqlServiceBrokerTransport.MaxReceiveBatchSize`, and `PoisonMessageGuard` constants against `ServiceBrokerServiceDefaults`.
4. **Run Wave 1 deterministic gate:**
   - `dotnet --version` (`10.`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
