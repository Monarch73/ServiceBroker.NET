# Wave 3: `ServiceBroker.Net.Service` — WebUI, Health Check & Interface Contracts

- **Execution Order:** Wave 3 of 4 (sequential `dotnet-implementer`, `Workspace: "inherit"`, after Wave 2 gate passes).
- **Source Findings:** [`docs/todo5.md`](../../todo5.md) Section 2 (`Service` Minors `#4`, `#7`, `#8`) + Batch 4 review bonus (`GET /api/v1/subscriptions` `.ProducesProblem(404)`).
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-2-service-core-minors.md`](./wave-2-service-core-minors.md), and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Extract Embedded WebUI SPA & Simplify JS (`Minor #4`)

1. Move the 509-line HTML/CSS/JS SPA from [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) into `src/ServiceBroker.Net.Service/WebUi/monitoring.html` (LF line endings, trailing LF).
2. Update [`ServiceBroker.Net.Service.csproj`](../../../src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj):
   ```xml
   <ItemGroup>
     <Content Remove="WebUi\monitoring.html" />
     <EmbeddedResource Include="WebUi\monitoring.html" LogicalName="ServiceBroker.Net.Service.WebUi.monitoring.html" />
   </ItemGroup>
   ```
3. Load the HTML once into a cached `private static readonly string WebUiHtml = LoadEmbeddedWebUiHtml();` via `typeof(MonitoringWebUiEndpoints).Assembly.GetManifestResourceStream("ServiceBroker.Net.Service.WebUi.monitoring.html")`, throwing `InvalidOperationException` if missing.
4. Remove the obsolete `DEAD_LETTER_REASONS` numeric map inside `monitoring.html` and simplify `formatReason(r)` to `return r ? String(r) : 'Unknown';` (`DeadLetterReason` already serializes as a string enum name via `JsonStringEnumConverter`).
5. Route `refreshAll()` error handling through `formatApiError(d, res.status)` (`const d = await readJsonSafe(res); if (!res.ok) throw new Error(formatApiError(d, res.status));`). Update [`ServiceComplexityAndManagementApiUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceComplexityAndManagementApiUnitTests.cs) count assertion from `7` → `8`.
6. Remove the `MonitoringWebUiEndpoints.cs` special-case allowlist from `ArchitectureGuardTests.RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup` ([`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs)).

---

## Step 2: Decouple `ServiceBrokerHealthCheck` via `IBrokerCatalogStore` (`Minor #7`)

1. Create `src/ServiceBroker.Net.Service/Persistence/BrokerReadinessCatalogSnapshot.cs` (`public sealed record`, full XML docs):
   ```csharp
   public sealed record BrokerReadinessCatalogSnapshot(
       bool IsBrokerEnabled,
       IReadOnlyDictionary<string, bool> QueueStatuses,
       (long TotalCount, long ErrorCount)? TransmissionQueueStats,
       long? DeadLetterQueueDepth);
   ```
2. Add `Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(string schemaName, bool checkTransmissionQueue, bool checkDeadLetterDepth, CancellationToken cancellationToken = default);` to [`IBrokerCatalogStore.cs`](../../../src/ServiceBroker.Net.Service/Persistence/IBrokerCatalogStore.cs).
3. Implement `ReadReadinessSnapshotAsync` in [`SqlBrokerCatalogStore.cs`](../../../src/ServiceBroker.Net.Service/Persistence/SqlBrokerCatalogStore.cs) using a single `SqlConnection`, short-circuiting with empty statuses and `null` stats when `!isBrokerEnabled` (preserving exact SQL query behavior).
4. Refactor [`ServiceBrokerHealthCheck.cs`](../../../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs):
   - Preserve the **single** `public` constructor (enforced by [`ServiceCoordinatorAndReplyDecompositionUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceCoordinatorAndReplyDecompositionUnitTests.cs)), replacing `ISqlConnectionFactory connectionFactory` with `IBrokerCatalogStore catalogStore`.
   - Remove `using Microsoft.Data.SqlClient;` and direct `SqlBrokerCatalogReader` calls.
   - Decompose `CheckHealthAsync` into focused private helpers: `CreateBaseHealthData`, `EvaluateQueueStatuses`, and `EvaluateDegradedThresholds`.
5. Update [`ServiceBrokerHealthCheckExtensions.cs`](../../../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheckExtensions.cs) to resolve `sp.GetRequiredService<IBrokerCatalogStore>()`.
6. Update all 4 affected test files:
   - [`ServiceComplexityAndManagementApiUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceComplexityAndManagementApiUnitTests.cs) (`FakeBrokerCatalogStore`)
   - [`Phase10ObservabilityUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Phase10ObservabilityUnitTests.cs)
   - [`ServiceBrokerAbstractionsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceBrokerAbstractionsUnitTests.cs)
   - [`Review3ServiceFixesIntegrationTests.cs`](../../../src/ServiceBroker.Net.Tests/Integration/Review3ServiceFixesIntegrationTests.cs)
7. Harden `BrokerGrpcAndManagement_ContainZeroSqlClientReferences` in [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs) to also scan `"Health"` and forbid `"SqlBrokerCatalogReader"` outside `Persistence/`.

---

## Step 3: `ITopologyModel` on `ITopologyStateProvider` & Unified 404 ProblemDetails (`Minor #8` + Bonus)

1. Widen [`ITopologyStateProvider.cs`](../../../src/ServiceBroker.Net.Service/Broker/ITopologyStateProvider.cs) `CurrentModel` from `TopologyModel` → `ITopologyModel`.
   - Update [`BrokerEngine.cs`](../../../src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs) (`public ITopologyModel CurrentModel => _currentModel;`), plus local/private parameter types in `DelayedRetryWorker.cs`, `InitiatorBusCleanerWorker.cs`, `ReplyEndpointManager.cs`, `RequestReplyCoordinator.cs`, `ServiceBrokerHealthCheck.cs`, `DeadLetterManagementService.cs`, `DialogMaintenanceService.cs`, `PipelineDiagnosticsService.cs`, and `TopologyManagementService.cs`.
   - Update the 6 unit test stubs (`EndpointReceiveCoordinatorSplitUnitTests.cs`, `ServiceBoundariesAndSqlDecouplingUnitTests.cs`, `ServiceBrokerAbstractionsUnitTests.cs`, `ServiceComplexityAndManagementApiUnitTests.cs`, `ServiceCoordinatorAndReplyDecompositionUnitTests.cs`, `ServiceTransportAndStoresUnitTests.cs`).
2. **[`ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs):**
   - Add `.ProducesProblem(StatusCodes.Status404NotFound)` on `GET /api/v1/subscriptions` (Batch 4 bonus).
   - Unify `DELETE /api/v1/subscriptions` `404` response to RFC 7807 `ProblemDetails` with `.ProducesProblem(StatusCodes.Status404NotFound)`:
     ```csharp
     Results.Problem(
         title: "Subscription not found",
         detail: $"No subscription matching message type '{request.MessageType}' and subscriber '{request.SubscriberService}' was found.",
         statusCode: StatusCodes.Status404NotFound,
         extensions: new Dictionary<string, object?>(StringComparer.Ordinal) { ["deleted"] = false })
     ```
   - Update `ServiceComplexityAndManagementApiUnitTests.cs` (`DELETE /api/v1/subscriptions` `404` test) to verify `application/problem+json`, `status == 404`, `title`, `detail`, and `deleted == false`.

---

## Step 4: Expand Tests & Run Wave 3 Gate

1. Expand `src/ServiceBroker.Net.Tests/Unit/Round3MinorPolishUnitTests.cs` with Wave 3 tests:
   - Embedded `monitoring.html` loads cleanly, contains zero `DEAD_LETTER_REASONS`, and uses `formatApiError(d, res.status)` in `refreshAll()`.
   - `ServiceBrokerHealthCheck` unit-tested with fake `IBrokerCatalogStore` across `Healthy`, `Degraded` (transmission errors/count, DLQ depth), and `Unhealthy` (`isBrokerEnabled == false`, disabled queue) with zero SQL.
2. Run sequentially:
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
