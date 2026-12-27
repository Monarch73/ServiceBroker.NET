# Wave 4 — Management REST API, Monitoring WebUI Panel & Live Browser E2E (Chrome DevTools MCP)

## Goal
Expose the 7 RBAC-protected Management REST API endpoints under `/api/v1/recurring` (including creating and editing **manual** schedules while keeping **gRPC-defined** schedules immutable to edits and applying operational controls to both origins), integrate live `Recurring Schedules` visibility, Create/Edit Manual Schedule modal, and operational controls (`Pause`, `Resume`, `Trigger Now`, `Delete`) into `monitoring.html` under strict SHA-256 CSP with zero inline handlers, and execute full Live Browser E2E verification using headed Chrome DevTools MCP (zero Playwright).

## Files to Create / Modify

### Part A — Management Configuration, RBAC & Diagnostics (`src/ServiceBroker.Net.Service/`)
1. **Modify `src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs`:**
   - Add `DefaultRecurringPeekCount = 50`, `MaxRecurringPeekCount = 500`.
2. **Modify `src/ServiceBroker.Net.Service/Configuration/ManagementOptions.cs` & `ManagementOptionsValidator.cs`:**
   - Add `DefaultRecurringPeekCount` (default `50`) and `MaxRecurringPeekCount` (default `500`); validate `>= 1` and `Default <= Max`.
3. **Modify `src/ServiceBroker.Net.Service/Security/ManagementRoleEvaluator.cs`:**
   - In `BuildCapabilities`: populate `CanManageRecurringSchedules: canOperate && canMutate`.
4. **Modify `src/ServiceBroker.Net.Service/Management/PipelineDiagnosticsService.cs`:**
   - Inject optional `IRecurringScheduleStore? recurringScheduleStore = null`.
   - Query `TryCountActiveRecurringAsync(model.SchemaName, cancellationToken)` (gracefully returning `0` on `IsInvalidObjectName` / `IsPermissionDenied`) and populate `PipelineOverviewDto.ActiveRecurringScheduleCount`.
5. **Create `src/ServiceBroker.Net.Service/Management/ManagementOperationConflictException.cs`** (inheriting `ServiceBrokerException`, mirroring `ManagementOperationForbiddenException` and `ManagementOperationValidationException`) and handle it in **`src/ServiceBroker.Net.Service/Management/ManagementApiExceptionFilter.cs`** -> `409 Conflict` (`title: "Resource conflict"`).
6. **Modify `src/ServiceBroker.Net.Service/Management/ManagementAuditEndpointFilter.cs`:**
   - In `ResolveSanitizedTarget`:
     - Check `routeValues.TryGetValue("key", out object? keyVal) && keyVal is string scheduleKey && !string.IsNullOrWhiteSpace(scheduleKey)` -> return `SanitizeTarget($"recurring:{scheduleKey}")`.
     - Check `context.Arguments` for `CreateManualRecurringScheduleRequest createReq` -> return `SanitizeTarget($"recurring:{createReq.ScheduleKey}")` (zero payload/header logging).
7. **Create `src/ServiceBroker.Net.Service/Management/RecurringScheduleManagementService.cs`:**
   - Dependencies: `ITopologyStateProvider`, `IRecurringScheduleStore`, `IRecurringScheduleService`, `IMessageSerializer`, `IOptions<ManagementOptions>?`, `IOptions<SqlServerTransportOptions>?`, `TimeProvider?`.
   - `ListRecurringSchedulesAsync(int? maxCount, bool payloadInspectionAuthorized, CancellationToken cancellationToken = default)`:
     - Computes `bool effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized;`.
     - Clamps `maxCount` to `1.._options.MaxRecurringPeekCount` (default `_options.DefaultRecurringPeekCount`).
     - Reads `ListAsync` + `GetCountsAsync`.
     - Maps each record to `RecurringScheduleDto` (including `Origin`) with `Headers = ManagementHeaderSanitizer.SanitizeHeadersForDto(envelope?.Headers, effectiveInspection)`, `Payload = effectiveInspection ? envelope?.Payload : null`, `PayloadRedacted = !effectiveInspection`.
   - `CreateManualRecurringScheduleAsync(CreateManualRecurringScheduleRequest request, bool payloadInspectionAuthorized, CancellationToken ct)`:
     - `ManagementGuard.EnsureWriteAllowed(_options, "Create manual recurring schedule");`
     - Validates `ScheduleKey` (`RecurringScheduleKeyValidator.IsValid`), `CronExpression.Parse`, `CronExpression.ResolveTimeZone`, `MisfirePolicy` (`Enum.IsDefined`), `OperationKind` (`Send` requires valid `TargetEndpoint`; `Publish` requires non-empty `MessageType`/`MessageTypes`), `TimeToLiveMs > 0` when specified, user `Headers` (reject empty keys or reserved `sb-` prefix), and non-null JSON `Payload` (enforcing `MaxMessageSizeBytes`) -> throws `ManagementOperationValidationException` (`400`) on failure.
     - Builds canonical `MessageEnvelope` with `SourceService = _topologyStateProvider.CurrentModel.BusInitiatorServiceUri` (existing `ITopologyModel` property), fresh UUIDv7 `MessageId`, `MessageKind` header, optional `PartitionKey` header, sanitized user headers, and serialized UTF-8 bytes.
     - Calls `_recurringScheduleService.CreateManualAsync(...)` translating `RecurringScheduleAlreadyExistsException` -> `ManagementOperationConflictException` (`409`).
     - Returns `RecurringScheduleDto` with redaction applied according to `_options.EnablePayloadInspection && payloadInspectionAuthorized`.
   - `UpdateManualRecurringScheduleAsync(string scheduleKey, UpdateManualRecurringScheduleRequest request, bool payloadInspectionAuthorized, CancellationToken ct)`:
     - `ManagementGuard.EnsureWriteAllowed(_options, "Update manual recurring schedule");`
     - Validates `scheduleKey` and request fields identically to `CreateManualRecurringScheduleAsync`, except `Payload` (`JsonElement?`) and `Headers` (`IReadOnlyDictionary<string, string>?`) are optional: when `null`, passes `HasPayloadUpdate = false` / `HasHeadersUpdate = false` so existing stored payload/headers are preserved verbatim (never clobbering redacted payloads).
     - Calls `_recurringScheduleService.UpdateManualAsync(...)` translating `RecurringScheduleOriginConflictException` -> `ManagementOperationForbiddenException` (`403` when targeting a `Grpc` schedule). Returns `null` when key is not found (`404`).
     - Returns `RecurringScheduleDto` with redaction applied according to `_options.EnablePayloadInspection && payloadInspectionAuthorized`.
   - `PauseRecurringScheduleAsync(string scheduleKey, CancellationToken ct)`: *(both `Grpc` and `Manual`)*
     - `ManagementGuard.EnsureWriteAllowed(_options, "Pause recurring schedule");`
     - Validates key (`RecurringScheduleKeyValidator.IsValid` -> else throw `ManagementOperationValidationException` -> `400`).
     - Calls `_recurringScheduleService.PauseAsync(...)`, returns `RecurringScheduleActionOutcome`.
   - `ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken ct)`: same guard + validation -> `ResumeAsync`. *(both `Grpc` and `Manual`)*
   - `TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken ct)`: same guard + validation -> `TriggerNowAsync`. *(both `Grpc` and `Manual`)*
   - `DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken ct)`: same guard + validation -> `DeleteAsync`. *(both `Grpc` and `Manual`)*
8. **Modify `src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs`:**
   - Register `services.AddSingleton<RecurringScheduleManagementService>();`.
9. **Modify `src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs`:**
   - Call `MapRecurringScheduleEndpoints(group)` inside `MapServiceBrokerManagementApi`:
     - `GET /api/v1/recurring` — `.WithName("ListRecurringSchedules")`, `.RequireAuthorization(ManagementAuthorizationPolicies.Viewer)`, passes `IsPayloadInspectionAuthorized(...)`, returns `200 OK` `RecurringSchedulesResponse`.
     - `POST /api/v1/recurring` — `.WithName("CreateManualRecurringSchedule")`, `.RequireAuthorization(ManagementAuthorizationPolicies.Operator)`, passes `IsPayloadInspectionAuthorized(...)`, returns `201 Created` (`Location: /api/v1/recurring/{key}`, `RecurringScheduleDto`), `400 Bad Request`, `403 Forbidden`, or `409 Conflict`.
     - `PUT /api/v1/recurring/{key}` — `.WithName("UpdateManualRecurringSchedule")`, `.RequireAuthorization(ManagementAuthorizationPolicies.Operator)`, passes `IsPayloadInspectionAuthorized(...)`, returns `200 OK` `RecurringScheduleDto`, `400 Bad Request`, `403 Forbidden` (if `Origin == Grpc` or `ReadOnlyMode`), or `404 ProblemDetails` (when not found).
     - `POST /api/v1/recurring/{key}/pause` — `.WithName("PauseRecurringSchedule")`, `.RequireAuthorization(ManagementAuthorizationPolicies.Operator)`, returns `200 OK` `RecurringScheduleActionResponse` or `404 ProblemDetails` when `!outcome.Found`.
     - `POST /api/v1/recurring/{key}/resume` — `.WithName("ResumeRecurringSchedule")`, `.RequireAuthorization(ManagementAuthorizationPolicies.Operator)`, returns `200 OK` `RecurringScheduleActionResponse` or `404 ProblemDetails` when `!outcome.Found`.
     - `POST /api/v1/recurring/{key}/trigger` — `.WithName("TriggerRecurringSchedule")`, `.RequireAuthorization(ManagementAuthorizationPolicies.Operator)`, returns `200 OK` `TriggerRecurringScheduleResponse` or `404 ProblemDetails` when `!outcome.Found`.
     - `DELETE /api/v1/recurring/{key}` — `.WithName("DeleteRecurringSchedule")`, `.RequireAuthorization(ManagementAuthorizationPolicies.Operator)`, returns `200 OK` `DeleteRecurringScheduleResponse` or `404 ProblemDetails` when `!deleted`.

### Part B — Embedded Monitoring WebUI (`src/ServiceBroker.Net.Service/WebUi/monitoring.html`)
Keep **strictly one `<script>` block** (auto-hashed by `MonitoringWebUiEndpoints` for SHA-256 CSP), **zero** inline event handlers (`onclick`, etc.), and escape all rendered strings with `esc(...)`:
1. **KPI Tile (`.kpi-grid`):**
   - Add `<div class="kpi"><div class="label">Recurring</div><div class="val" id="kpiRecurring">-</div></div>` right after `kpiScheduled`, populated from `d.activeRecurringScheduleCount ?? 0` in `renderOverview`.
2. **Tab Bar (`.tabs`):**
   - Add `<button id="tab-btn-recurring" type="button" class="tab" role="tab" aria-selected="false" aria-controls="tab-recurring" data-tab="recurring">Recurring Schedules</button>` right after `tab-btn-scheduled`.
3. **Panel (`<section id="tab-recurring" class="panel" role="tabpanel" aria-labelledby="tab-btn-recurring">`):**
   - Header: `<h2>Recurring CRON Schedules ([sb].[RecurringSchedules])</h2>` + `<button id="btnCreateRecurring" type="button" class="primary">+ Create Manual Schedule</button>` + `<button id="btnRefreshRecurring" type="button">Refresh Recurring</button>`.
   - Banner: `<div id="recurringActionNotice" class="banner banner-info" role="status" aria-live="polite" style="display:none;margin-bottom:10px;"></div>`
   - Summary: `<div id="recurringStatus" class="muted" style="margin-bottom:8px;"></div>`
   - Table (`tbody id="recurringBody"`):
     - Columns: `Schedule Key`, `Origin`, `CRON / Timezone`, `Kind / Target`, `Status`, `Next Fire (UTC)`, `Last Fire (UTC)`, `Fires`, `Payload`, `Actions`.
     - Origin badge: `<span class="badge badge-info">gRPC</span>` when `s.origin === 'Grpc'` (or `0`), `<span class="badge badge-ok">Manual</span>` when `s.origin === 'Manual'` (or `1`).
     - Status badge: `<span class="badge badge-ok">Active</span>` when `!s.isPaused`, `<span class="badge badge-warn">Paused</span>` when `s.isPaused`.
     - Payload cell: `s.payloadRedacted ? '<span class="muted">[REDACTED]</span>' : esc(s.payload ? JSON.stringify(s.payload) : '')`.
     - Action buttons (all wired via delegated `document.addEventListener('click', ...)`):
       - **Manual only:** `<button type="button" data-action="edit-recurring" data-schedule-key="${esc(s.scheduleKey)}">Edit</button>` (NEVER rendered for `Grpc` rows).
       - Active (both origins): `<button type="button" data-action="pause-recurring" data-schedule-key="${esc(s.scheduleKey)}">Pause</button>`
       - Paused (both origins): `<button type="button" data-action="resume-recurring" data-schedule-key="${esc(s.scheduleKey)}" class="primary">Resume</button>`
       - Always (both origins): `<button type="button" data-action="trigger-recurring" data-schedule-key="${esc(s.scheduleKey)}">Trigger Now</button>`
       - Always (both origins): `<button type="button" data-action="delete-recurring" data-schedule-key="${esc(s.scheduleKey)}" class="danger">Delete</button>`
4. **Create / Edit Manual Schedule Modal (inside `monitoring.html`, strict single-script CSP, zero inline handlers):**
   - Accessible `<div id="recurringModal" class="auth-overlay" role="dialog" aria-modal="true" aria-labelledby="recurringModalTitle" style="display:none">` containing form `#recurringForm`:
     - `ScheduleKey` (required, disabled/read-only in Edit mode)
     - `CronExpression`, `TimeZoneId` (default `UTC`), `MisfirePolicy` (`SkipMissed` / `FireOnceIfMissed`), `OperationKind` (`Send` / `Publish`)
     - `TargetEndpoint` (shown/required for `Send`), `MessageType` (primary logical URN), `PartitionKey` (optional), `TimeToLiveMs` (optional)
     - `Payload` JSON `<textarea>` and optional `Headers` JSON `<textarea>`
     - Client-side JSON validation and inline `#recurringModalError` banner surfacing server `ProblemDetails` messages (`400`/`403`/`409`) without closing the modal.
     - **Redaction-safe Edit UX:** when editing a `Manual` schedule with `payloadRedacted === true`, leave `Payload` and `Headers` textareas blank and display an explicit hint (`"Payload/headers are redacted; leave blank to preserve existing stored values."`), omitting `payload`/`headers` from the `PUT` JSON body when blank. When `!payloadRedacted`, prefill the existing JSON payload and headers.
5. **JavaScript wiring:**
   - Add `canManageRecurringSchedules: false` to `getCaps()` fallback object.
   - In `applyCapabilities()`: gate `#btnCreateRecurring` and `button[data-action="edit-recurring"], button[data-action="pause-recurring"], button[data-action="resume-recurring"], button[data-action="trigger-recurring"], button[data-action="delete-recurring"]` — `style.display = canOperateTier ? '' : 'none';`, `disabled = readOnly || !caps.canManageRecurringSchedules;`.
   - In `switchTab(name)`: add `else if (name === 'recurring') loadRecurring(false);`.
   - Cache latest loaded recurring rows by `scheduleKey` in memory so `openEditRecurringModal(key)` populates fields cleanly without storing raw payloads in DOM `data-*` attributes.
   - Add `setRecurringNotice`, `loadRecurring`, `openCreateRecurringModal`, `openEditRecurringModal`, `closeRecurringModal`, `submitRecurringForm`, `pauseRecurring`, `resumeRecurring`, `triggerRecurring`, `deleteRecurring` calling `apiFetch` (automatically attaching `X-Requested-With: ServiceBrokerWebUi` CSRF header + auth credentials), refreshing overview and recurring table after mutations.
   - Attach `#btnCreateRecurring`, `#btnRefreshRecurring`, `#recurringForm` submit, modal cancel/Escape close listeners, and extend delegated click handler for all 5 `data-action` values.

### Part C — Management REST API Unit & Integration Tests
1. **Create `src/ServiceBroker.Net.Tests/Unit/RecurringScheduleManagementTests.cs` (`[TestCategory(TestCategories.Unit)]`):**
   - `GET /api/v1/recurring` returns `origin` (`Grpc` vs `Manual`) and redacts payloads & sensitive headers when `EnablePayloadInspection = false` OR when `EnablePayloadInspection = true` without `PayloadReader`; exposes payload only when BOTH are true.
   - `POST /api/v1/recurring` returns `201 Created` (`Location: /api/v1/recurring/{key}`) for valid `Manual` schedule creation (`Send` and `Publish`), `400 Bad Request` for invalid key/CRON/timezone/JSON/reserved `sb-` headers, `403 Forbidden` for `Viewer`, `ReadOnlyMode`, or missing CSRF header, and `409 Conflict` when `ScheduleKey` already exists (for **either** `Grpc` or `Manual` origin).
   - `PUT /api/v1/recurring/{key}` returns `200 OK` when editing a `Manual` schedule (preserving `IsPaused`), preserves stored `Payload`/`Headers` verbatim when omitted/`null` (even when `EnablePayloadInspection = false` or caller lacks `PayloadReader`), returns `403 Forbidden` when targeting a `Grpc` schedule (or `Viewer`/`ReadOnlyMode`/missing CSRF), `404 Not Found` for unknown keys, and `400 Bad Request` for invalid input.
   - `Viewer` receives `200 OK` on `GET /api/v1/recurring` and `403 Forbidden` on `POST`/`PUT`/`pause`/`resume`/`trigger`/`delete`; `GET /api/v1/auth/me` reports `canManageRecurringSchedules = false`.
   - `Operator` receives `200 OK` on `pause`/`resume`/`trigger`/`delete` for **both** `Grpc` and `Manual` origins when writable, and `403 Forbidden` when `ReadOnlyMode = true` (with `canManageRecurringSchedules = false`).
   - Invalid `ScheduleKey` returns `400 Bad Request`; unknown `ScheduleKey` returns `404 Not Found` `ProblemDetails`.
   - Missing CSRF header (`X-Requested-With`) rejected with `403 Forbidden` on mutating endpoints.
   - Audit filter emits `EventId 6106` with `target='recurring:{key}'` across `POST`, `PUT`, `pause`, `resume`, `trigger`, and `DELETE`, with zero payload/header/secret leakage.
   - `MonitoringWebUiEndpoints` unit test confirms embedded `monitoring.html` still produces a valid single-script SHA-256 CSP header with zero inline event handlers (`on\w+=`).

### Part D — Live Browser E2E Verification via Headed Chrome DevTools MCP (Zero Playwright)
Start a real SQL Server container (or existing local SQL Server) + `ServiceBroker.Net.Service` (running against it) + a client registering 2 recurring schedules (one `Send`, one `Publish`), and verify directly in **headed Chrome DevTools MCP** (`new_page` / `navigate_page` / `take_snapshot` / `click` / `fill` / `list_console_messages` / `list_network_requests` / `take_screenshot`):
1. **Anonymous Writable Mode (Payload Inspection OFF):**
   - Navigate to `http://localhost:<httpPort>/`.
   - Assert `0` console errors, `0` CSP violations, `0` failed network requests.
   - Verify `Recurring` KPI tile displays `2`.
   - Click `Recurring Schedules` tab -> verify both gRPC schedules render with `ScheduleKey`, `gRPC` origin badge, CRON expression, timezone, `Active` badge, `Next Fire (UTC)`, `TotalFireCount`, `[REDACTED]` payload, and **NO `Edit` button** on either gRPC row.
   - Click **+ Create Manual Schedule**, submit a duplicate `ScheduleKey` matching a gRPC row -> verify inline `409 Conflict` error inside modal (modal stays open).
   - Submit a new `Manual` schedule -> verify modal closes, row appears with `Manual` origin badge, `[REDACTED]` payload, and an **`Edit`** button, and `Recurring` KPI increments to `3`.
   - Click **Edit** on the `Manual` row -> verify `ScheduleKey` is disabled, `Payload`/`Headers` are blank with explicit preserve-redacted hint; change CRON expression and save -> verify CRON updates and existing redacted payload remains intact (triggering fires valid JSON payload).
   - Exercise operational controls across **both** origins:
     - Click **Pause** on gRPC schedule #1 -> confirm status badge flips to `Paused`, `Pause` button becomes `Resume`, `Recurring` KPI decrements to `2`.
     - Click **Trigger Now** on paused gRPC schedule #1 -> confirm notice shows dispatched `MessageId`, `Fires` increments by `1`, and status remains `Paused`.
     - Click **Resume** on gRPC schedule #1 -> confirm status badge returns to `Active` and `Next Fire (UTC)` repopulates.
     - Click **Delete** on gRPC schedule #2 and on the `Manual` schedule (accepting confirmation dialogs via `handle_dialog`) -> confirm both rows disappear and count updates to `1`.
2. **Authenticated RBAC + `ReadOnlyMode` Verification:**
   - Restart broker with `Management:Mode=ApiKey` (`viewer-key` = `viewer` role, `operator-key` = `operator` role) and `EnablePayloadInspection=false`:
     - Authenticate as `viewer` in the WebUI auth modal -> verify `Recurring Schedules` table renders read-only with `+ Create Manual Schedule` and **all** `Edit`/`Pause`/`Resume`/`Trigger Now`/`Delete` buttons hidden.
     - Sign out and authenticate as `operator` -> verify `+ Create Manual Schedule`, `Edit` (on `Manual` rows only), and operational buttons appear and work.
   - Restart broker with `ReadOnlyMode=true`:
     - Verify `Read-Only Mode` badge appears and `+ Create Manual Schedule` plus all `Edit`/`Pause`/`Resume`/`Trigger Now`/`Delete` buttons are **disabled** (`disabled = true`), with `0` console errors.

## Verification Gate
1. `dotnet format ServiceBroker.Net.slnx --verify-no-changes`
2. `dotnet build ServiceBroker.Net.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`)
3. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`
4. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter "FullyQualifiedName~RecurringSchedulingIntegrationTests" --verbosity normal`
5. Headed Chrome DevTools MCP Live Browser E2E checklist completed with `0` console errors and `0` CSP violations.
