# Wave 1: Management API Exception Filter, ProblemDetails Unification & Diagnostics Decomposition

- **Execution Order:** Wave 1 of 3 (sequential `dotnet-implementer`, `Workspace: "inherit"`).
- **Target Findings:** [`docs/todo4.md`](../../todo4.md) `ServiceBroker.Net.Service` **Major #5** (`ManagementApiEndpoints`, `PipelineDiagnosticsService`) and **Minor #6** remaining item (unify RFC 7807 `ProblemDetails` error responses on `/api/v1` and align [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs)).
- **Prerequisites:** Read [`README.md`](./README.md) and [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Step 1: Extract `ManagementEndpointErrorMetadata` & `ManagementApiExceptionFilter` (`RCS1060`)

Create these 2 single-type files under `src/ServiceBroker.Net.Service/Management/` with LF endings and `namespace ServiceBroker.Net.Service.Management;`:

1. **`ManagementEndpointErrorMetadata.cs`** (`internal sealed record`):
   ```csharp
   internal sealed record ManagementEndpointErrorMetadata(
       string FailureTitle,
       bool CatchAllNonFatalAsServiceUnavailable = false);
   ```

2. **`ManagementApiExceptionFilter.cs`** (`internal sealed class : IEndpointFilter`):
   - Define `PascalCase` constants at the top of the class:
     - `private const string DefaultFailureTitle = "Management operation failed";`
     - `private const string ForbiddenTitle = "Operation forbidden";`
     - `private const string ValidationFailedTitle = "Validation failed";`
     - `private const string ResourceNotFoundTitle = "Resource not found";`
   - Resolve `ManagementEndpointErrorMetadata? metadata = context.HttpContext.GetEndpoint()?.Metadata.GetMetadata<ManagementEndpointErrorMetadata>();`.
   - `string failureTitle = metadata?.FailureTitle ?? DefaultFailureTitle;`
   - `bool catchAll = metadata?.CatchAllNonFatalAsServiceUnavailable ?? false;`
   - Wrap `return await next(context).ConfigureAwait(false);` and map:
     - `catch (ManagementOperationForbiddenException ex)` → `Results.Problem(title: ForbiddenTitle, detail: SensitiveDataRedactor.ScrubSecrets(ex.Message), statusCode: StatusCodes.Status403Forbidden)`
     - `catch (Exception ex) when (ex is ManagementOperationValidationException or ServiceBrokerConfigurationException)` → `Results.Problem(title: ValidationFailedTitle, detail: SensitiveDataRedactor.ScrubSecrets(ex.Message), statusCode: StatusCodes.Status400BadRequest)`
     - `catch (Exception ex) when (SqlTransientErrorDetector.IsSqlException(ex))` → scrub `ex.Message`; if `SqlTransientErrorDetector.IsInvalidObjectName(ex)` return `Results.Problem(title: ResourceNotFoundTitle, detail: scrubbed, statusCode: StatusCodes.Status404NotFound)`, else return `Results.Problem(title: failureTitle, detail: scrubbed, statusCode: StatusCodes.Status503ServiceUnavailable)`
     - `catch (Exception ex) when (catchAll && ex is not OutOfMemoryException and not OperationCanceledException)` → `Results.Problem(title: failureTitle, detail: SensitiveDataRedactor.ScrubSecrets(ex.Message), statusCode: StatusCodes.Status503ServiceUnavailable)`
   - Keep zero `Microsoft.Data.SqlClient` references inside `Management/` (use `SqlTransientErrorDetector` from `Infrastructure/`).

---

## Step 2: Refactor [`ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs)

1. Attach `.AddEndpointFilter(new ManagementApiExceptionFilter())` once on the `/api/v1` `RouteGroupBuilder` (requires zero extra DI registrations in callers or tests).
2. Decompose `MapServiceBrokerManagementApi` into focused private static route-group mapping helpers:
   - `MapDiagnosticsAndTopologyEndpoints(RouteGroupBuilder group)`
   - `MapDeadLetterEndpoints(RouteGroupBuilder group)`
   - `MapSubscriptionEndpoints(RouteGroupBuilder group)`
   - `MapAdminEndpoints(RouteGroupBuilder group)`
   - Small private static handler methods for each route so route registration stays flat and easy to scan.
3. Attach `.WithMetadata(new ManagementEndpointErrorMetadata(...))` to every route with its exact existing failure title:
   - `GET /diagnostics/overview`: `new("Diagnostics query failed", CatchAllNonFatalAsServiceUnavailable: true)`
   - `GET /topology/script`: `new("Topology script generation failed")`
   - `POST /topology/validate`: `new("Topology validation failed")`
   - `GET /endpoints/{name}/dlq`: `new("DLQ peek failed")`
   - `POST /endpoints/{name}/dlq/replay`: `new("DLQ replay failed")`
   - `DELETE /endpoints/{name}/dlq`: `new("DLQ purge failed")`
   - `GET /subscriptions`: `new("Subscription listing failed")`
   - `DELETE /subscriptions`: `new("Subscription deletion failed")`
   - `POST /admin/cleanup-dialogs`: `new("Administrative dialog cleanup failed")`
4. Replace all error `.Produces(StatusCodes.Status400BadRequest / 403 / 404 / 503)` annotations with `.ProducesProblem(StatusCodes.Status...)` to accurately reflect RFC 7807 `ProblemDetails` in OpenAPI metadata. Preserve `DELETE /api/v1/subscriptions`'s non-exception domain responses (`Results.Ok(new { deleted = true })` / `Results.NotFound(new { deleted = false })`).
5. Remove all 9 inline `try/catch` blocks, all `new { error = ... }` ad-hoc error payloads, and private `MapSqlError`.

---

## Step 3: Align [`MonitoringWebUiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs) JS Error Parsing

1. Add a single JS helper near the other response helpers inside the WebUI script:
   ```js
   function formatApiError(d, status) {
     return (d && (d.detail || d.error || d.title)) || ('HTTP ' + status);
   }
   ```
2. Replace all 7 ad-hoc `(d.error || ...)` expressions (`loadDlq`, `replayDlq`, `purgeDlq`, `deleteSub`, `loadTopologyScript`, `validateTopology`, `runDialogCleanup`) with `formatApiError(d, res.status)` so RFC 7807 `ProblemDetails.detail` renders cleanly in browser notices and alerts.
3. Do NOT rewrite the HTML/CSS/JS asset layout in this batch (moving the SPA to `<EmbeddedResource>` belongs to **Minor #2**).

---

## Step 4: Decompose [`PipelineDiagnosticsService.cs`](../../../src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs)

Shrink `GetOverviewAsync` from ~107 lines to ~35 lines by extracting focused private helpers:
1. `BuildEndpointDiagnostics(TopologyModel model, BrokerDiagnosticsCatalogSnapshot snapshot)` — orchestrates configured + dynamically discovered endpoints.
2. `CreateConfiguredEndpointDto(EndpointTopologyModel ep, IReadOnlyDictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats)`
3. `IsDiscoveredUserEndpointQueue(string queueName, TopologyModel model, IReadOnlySet<string> seenQueueNames)`
4. `CreateDiscoveredEndpointDto(string queueName, (bool IsReceiveEnabled, long RowCount) stat, TopologyModel model, BrokerDiagnosticsCatalogSnapshot snapshot)`
5. `DetermineHealthStatus(bool isBrokerEnabled, IReadOnlyList<EndpointDiagnosticsDto> endpoints, BrokerDiagnosticsCatalogSnapshot snapshot)`
6. `GetQueueRowCount(IReadOnlyDictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats, string queueName)`

Preserve exact DTO field values, ordering (`OrderBy` ordinal ignore-case for discovered queues), and read-only purity (verified by [`ServiceManagementSplitUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceManagementSplitUnitTests.cs)).

---

## Step 5: Wave 1 Tests & Verification Gate

1. Create `src/ServiceBroker.Net.Tests/Unit/ServiceComplexityAndManagementApiUnitTests.cs` (`[TestClass]`, `[TestCategory(TestCategories.Unit)]`) covering Wave 1:
   - `ManagementApiExceptionFilter` direct invocation tests:
     - `ManagementOperationForbiddenException` → `403` `ProblemDetails` with scrubbed `detail`.
     - `ManagementOperationValidationException` and `ServiceBrokerConfigurationException` → `400` `ProblemDetails`.
     - SQL invalid object error (`208`) → `404` `ProblemDetails`.
     - Transient SQL error → `503` `ProblemDetails` using endpoint metadata `FailureTitle` and scrubbed `detail`.
     - Non-SQL exception when `CatchAllNonFatalAsServiceUnavailable = true` → `503` `ProblemDetails` with scrubbed `detail`; when `false` → rethrows.
     - `OperationCanceledException` is NOT swallowed when `CatchAllNonFatalAsServiceUnavailable = true`.
   - Minimal API `MapServiceBrokerManagementApi` HTTP test verifying `/api/v1` error responses return `application/problem+json` `ProblemDetails` with scrubbed secrets, and `DELETE /api/v1/subscriptions` still returns `404 { deleted = false }` when not found.
   - `MonitoringWebUiEndpoints` HTML test asserting `formatApiError` reads `d.detail` across all 7 management error call sites (zero leftover `d.error ||` literals).
   - `PipelineDiagnosticsService` unit tests covering configured endpoints, dynamically discovered schema queues (skipping retry, bus, reply, DLQ, and non-prefixed queues), and `Healthy` / `Degraded` / `Unhealthy` status determination.
2. Run Wave 1 deterministic gate sequentially:
   - `dotnet --version` (starts with `10.`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
   - `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal`
