# Wave 4 — Management API, Monitoring WebUI, SQL Server Integration & Live Browser E2E

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`) + Headed Chrome DevTools MCP
- **Primary Acceptance Criteria:** `AC-5`, `AC-6`, `AC-7`, `AC-8`, `AC-10`, `AC-13`, `AC-14`, `AC-15`, `AC-16`

---

## 1. Goal

Expose routing key patterns, header filters, `BindingKey`-scoped retirement, and `AlternateEndpoint` diagnostics in the Management REST API and Monitoring WebUI (`monitoring.html` under strict SHA-256 CSP), verify end-to-end SQL Server 2022 behavior (including `[sb].[sp_Publish]`, Schema v5 -> v6 upgrade, `ValidateOnly`, and least-privilege roles), and run live browser E2E verification via headed Chrome DevTools MCP.

---

## 2. Files to Modify

### 2.1 Management Services (`src/ServiceBroker.Net.Service/Management/`)
1. **Modify `src/ServiceBroker.Net.Service/Management/SubscriptionManagementService.cs`:**
   - Pass `request.BindingKey` to `_subscriptions.DeleteSubscriptionAsync(...)` so callers can retire an individual filtered binding without deleting sibling bindings.
2. **Modify `src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs`:**
   - Inject `IOptions<SqlServerTransportOptions>? transportOptions = null` (optional trailing parameter preserving existing constructor callers) and populate `PipelineOverviewDto.AlternateEndpoint` from `_transportOptions?.AlternateEndpoint`.
3. **Modify `src/ServiceBroker.Net.Service/Management/RecurringScheduleManagementService.cs`:**
   - Validate optional `request.RoutingKey` via `RoutingKeyValidator.ValidateOptionalRoutingKey` on create/update manual recurring schedule, stamp `envelope.RoutingKey` + `sb-routing-key`, and map `RoutingKey` onto `RecurringScheduleDto`.

### 2.2 Monitoring WebUI (`src/ServiceBroker.Net.Service/WebUi/monitoring.html`)
Maintain single `<script>` block (automatic SHA-256 CSP in `MonitoringWebUiEndpoints.cs`), zero inline event handlers, strict `esc(...)` HTML escaping:
4. **Modify `src/ServiceBroker.Net.Service/WebUi/monitoring.html`:**
   - **Overview Endpoints table:** When `d.alternateEndpoint` matches `e.endpointName` (case-insensitive), render `<span class="badge badge-info" title="Global alternate fallback endpoint">Alternate</span>` next to the endpoint name.
   - **Subscriptions tab table (`#tab-subscriptions`):**
     - Update headers to 7 columns: `Message Type URN | Endpoint | Routing Key Pattern | Header Filters | Subscriber Service | Last Seen (UTC) | Action`.
     - Update empty-state `colspan` from `5` to `7`.
     - Render `Routing Key Pattern`: `<span class="badge badge-info mono">${esc(s.routingKeyPattern)}</span>` when present, else `<span class="badge badge-muted">Any key</span>`.
     - Render `Header Filters`: if `s.headerFilters` has entries, render `<span class="badge ${s.matchAllHeaders !== false ? 'badge-ok' : 'badge-warn'}">${s.matchAllHeaders !== false ? 'ALL' : 'ANY'}</span>` plus escaped pills `<span class="badge badge-muted mono">${esc(k)}=${esc(v)}</span>`; else `<span class="muted">None</span>`.
     - On `Retire` button: attach `data-binding-key="${esc(s.bindingKey ?? '')}"`; update click delegation and `deleteSub(mt, svc, bindingKey)` to send `{ messageType: mt, subscriberService: svc, bindingKey }` and include pattern summary in confirmation prompt.

---

## 3. Verification Tests (Wave 4)

### 3.1 Management Unit Tests
1. **Update / Create `src/ServiceBroker.Net.Tests/Unit/SubscriptionManagementServiceTests.cs`:**
   - Listing returns `BindingKey`, `RoutingKeyPattern`, `HeaderFilters`, `MatchAllHeaders`.
   - `DeleteSubscriptionAsync` with explicit `BindingKey` deletes only that binding; with `null` deletes all bindings for `(MessageType, SubscriberService)`.
   - `PipelineDiagnosticsService` exposes configured `AlternateEndpoint`.

### 3.2 Real SQL Server 2022 Integration Tests (`Testcontainers.MsSql`)
2. **Create `src/ServiceBroker.Net.Tests/Integration/TopicHeaderAndAlternateRoutingIntegrationTests.cs` (`[TestCategory(TestCategories.Integration)]`):**
   - **Topic wildcard fan-out + zero duplicate delivery:** 3 endpoints (`ep-eu` bound to `orders.eu.*` AND `orders.#`, `ep-us` bound to `orders.us.*`, `ep-all` unfiltered) -> publishing `orders.eu.created` delivers strictly 1 copy to `ep-eu`, 0 to `ep-us`, 1 to `ep-all`; consumer reads `context.RoutingKey == "orders.eu.created"`.
   - **Header routing (`All` / `Any`) & combined topic + header (AND):** verify exact subset delivery, case-insensitive header keys, case-sensitive values, and `sb-source = tsql` matching.
   - **T-SQL `[sb].[sp_Publish]` wildcard + header matching + `THROW 51012`:**
     - Execute `EXEC [sb].[sp_Publish]` as least-privilege `sb_sql_producer` with `@RoutingKey = N'orders.eu.created'` and `@HeadersJson = N'{"x-tier":"vip"}'` -> verifies exact `@MatchedSubscribers`, deduplicated delivery, `'routingKey'` in JSON envelope, and `sb-source = tsql` header filter match!
     - Invalid `@RoutingKey` (`N'orders.*.bad'`, `N'orders..bad'`) raises `THROW 51012`.
   - **Alternate endpoint (global & per-URN override) + loop prevention:**
     - Unmatched publish lands on `AlternateEndpoint` with `sb-alternate-reason = "no-matching-subscribers"`, `sb-alternate-endpoint`, preserved `RoutingKey`, `PublishResponse.SubscriberCount == 0`, `RoutedToAlternate == true`.
     - Per-URN `AlternateEndpointsByMessageType` overrides global `AlternateEndpoint`.
     - Republishing an already alternate-routed message does NOT re-enter `AlternateEndpoint` (loop guard).
   - **Schema v5 -> v6 upgrade & `ValidateOnly`:**
     - Seed a Schema v5 `[sb].[Subscriptions]` table (2-column PK) with existing rows, run Schema v6 `AutoCreate` -> existing rows preserved with `BindingKey = ""`, new 3-column PK and `[sb].[fn_MatchRoutingKey]` present, `ValidateOnly` passes, and `ValidateOnly` fails cleanly when `fn_MatchRoutingKey` or `BindingKey` column is dropped.
   - **Management API `BindingKey` retirement:**
     - Endpoint with 2 filtered bindings -> `DELETE /api/v1/subscriptions` with Binding 1's `BindingKey` retires ONLY Binding 1 while Binding 2 stays active and continues receiving matching publishes.

### 3.3 Live Browser E2E via Headed Chrome DevTools MCP (Zero Playwright)
Run against live SQL Server 2022 + `ServiceBroker.Net.Service` (configured with `AlternateEndpoint = "unroutable"` and live gRPC clients):
- Open `http://localhost:<httpPort>/` via headed Chrome DevTools MCP.
- Assert **0 console errors**, **0 CSP violations**, **0 failed API responses**.
- Overview tab: confirm `Alternate` badge renders on the `unroutable` endpoint row.
- Subscriptions tab: confirm unfiltered (`Any key` / `None`), topic wildcard (`orders.eu.*`), header filter (`ALL` / `ANY` + escaped `key=value` pills), and dual-binding rows render cleanly with zero layout overflow or unescaped HTML.
- Click `Retire` on ONE binding of a dual-bound endpoint -> confirm confirmation dialog + single-binding removal while sibling binding remains visible after refresh.
- Verify RBAC: `Viewer` role / `ReadOnlyMode` hides or disables `Retire`; `Operator` succeeds.

---

## 4. Verification Gate (Wave 4)
```powershell
dotnet format ServiceBroker.Net.slnx --verify-no-changes
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter "FullyQualifiedName~TopicHeaderAndAlternateRoutingIntegrationTests"
# Plus headed Chrome DevTools MCP Live Browser E2E sign-off
```
