# Wave 2 — Auth Handlers, RBAC Policies, CSRF & Audit Filters, Endpoints & Host Wiring

## Goal

Implement all 5 named Management authentication handlers/configurators, hierarchical RBAC policies with RFC 7807 `ProblemDetails` `401`/`403` responses, cookie CSRF protection, structured mutation audit logging, `/api/v1/auth/*` endpoints, payload-inspection RBAC across Management services, always-anonymous health probes, and unconfigured-host OpenAPI protection.

---

## Files to Create / Modify

### 1. Auth Handlers, Policies & Middleware (`src/ServiceBroker.Net.Service/Security/`)
- **Create `ManagementApiKeyAuthenticationOptions.cs`** (`AuthenticationSchemeOptions`)
- **Create `ManagementApiKeyAuthenticationHandler.cs`**
  - Reads `BrokerSecurityHeaders.ManagementApiKeyHeaderName` (`x-api-key`) from `Request.Headers`; rejects missing/empty/duplicate (`Count != 1`).
  - Verifies against `Management.ApiKeys` via shared `ApiKeyHashVerifier.TryVerify` (constant-time full scan).
  - Sets `ClaimTypes.NameIdentifier`, `ClaimTypes.Name`, and `ClaimTypes.Role` claims; emits `EventId 6103` (`Debug`) / `6104` (`Warning`) and `ServiceBrokerMetrics.RecordAuthenticationAttempt`.
- **Create `ManagementJwtBearerOptionsConfigurator.cs`** (`IConfigureNamedOptions<JwtBearerOptions>` for `BrokerSecuritySchemes.ManagementJwtBearer`)
  - Uses shared `JwtBearerOptionsHelper.Apply`.
  - Attaches `JwtBearerEvents` logging `6103`/`6104` (zero raw tokens) and recording `ServiceBrokerMetrics.RecordAuthenticationAttempt`.
- **Create `ManagementCookieOptionsConfigurator.cs`** (`IConfigureNamedOptions<CookieAuthenticationOptions>` for `BrokerSecuritySchemes.ManagementCookie`)
  - `HttpOnly = true`, `SameSite = SameSiteMode.Strict`, `Path = "/"`, `IsEssential = true`, `SecurePolicy = RequireHttpsMetadata ? CookieSecurePolicy.Always : CookieSecurePolicy.SameAsRequest`, `ExpireTimeSpan = CookieExpiration`, `SlidingExpiration`.
  - `OnRedirectToLogin` returns `401` `application/problem+json`; `OnRedirectToAccessDenied` returns `403` `application/problem+json` (never `302` HTML redirects).
- **Create `ManagementOidcOptionsConfigurator.cs`** (`IConfigureNamedOptions<OpenIdConnectOptions>` for `BrokerSecuritySchemes.ManagementOidc`)
  - Authorization Code + PKCE (`ResponseType = OpenIdConnectResponseType.Code`, `UsePkce = true`), `SignInScheme = BrokerSecuritySchemes.ManagementCookie`, `MapInboundClaims = false`, `SaveTokens = false`.
  - `OnRemoteFailure` logs `6104` (zero secrets/tokens), redirects safely to `/?authError=oidc_failed`, and calls `context.HandleResponse()`.
- **Create `ManagementForwardedHeadersAuthenticationOptions.cs`** (`AuthenticationSchemeOptions`)
- **Create `ManagementForwardedHeadersAuthenticationHandler.cs`**
  - Reads the raw TCP peer `IPAddress` captured in `HttpContext.Items` (prior to `UseForwardedHeaders`) and validates via `TrustedProxyMatcher`. Untrusted peer IP immediately fails with `401` even if proxy headers are present.
  - Optionally checks `X-Forwarded-Proto: https` when `RequireHttpsForwardedProto == true`.
  - Rejects missing/empty/duplicate (`Count != 1`) `UserHeaderName` headers and any control characters (`\r`, `\n`, `\0`) in user/role headers.
  - Splits `RolesHeaderName` using configured `RoleDelimiters`; logs `6103`/`6104` and records `ServiceBrokerMetrics.RecordAuthenticationAttempt`.
- **Create `ManagementRoleRequirement.cs`** (`IAuthorizationRequirement`, holds `ManagementRoleTier Tier`)
- **Create `ManagementRoleAuthorizationHandler.cs`** (`AuthorizationHandler<ManagementRoleRequirement>`)
  - Auto-succeeds when `Management.Mode == ManagementAuthMode.Anonymous`.
  - Otherwise resolves `BrokerPrincipal` via `BrokerPrincipalResolver.ResolveForManagement` and evaluates `ManagementRoleEvaluator.HasTier`.
- **Create `ManagementAuthorizationMiddlewareResultHandler.cs`** (`IAuthorizationMiddlewareResultHandler`)
  - Handles Management policy challenges/forbids with consistent RFC 7807 `ProblemDetails` JSON (`401` / `403`), logs `EventId 6105` on forbid, records `ServiceBrokerMetrics.RecordAuthorizationDenied`, and delegates non-Management endpoints to the default `AuthorizationMiddlewareResultHandler`.
- **Create `ManagementSecurityStartupHostedService.cs`** (`IHostedService`)
  - Emits `EventId 6101` (`AnonymousManagementAuthWarning`) when `Management.Mode == Anonymous` outside `Development`.
  - Emits `EventId 6102` (`InsecureManagementAuthWarning`) outside `Development` when `RequireHttpsMetadata == false` (`JwtBearer`/`OpenIdConnect`) or `RequireHttpsForwardedProto == false` (`ForwardedHeaders`).
- **Create `ManagementSecurityRegistrationExtensions.cs`** (`AddServiceBrokerManagementSecurity(this IServiceCollection, ManagementAuthMode)`)
  - Registers `ManagementRoleEvaluator`, `TrustedProxyMatcher`, `ManagementRoleAuthorizationHandler`, `ManagementAuthorizationMiddlewareResultHandler`, `ManagementSecurityStartupHostedService`, named options configurators, and **only** the active Management auth scheme(s) without setting global `DefaultScheme`/`DefaultChallengeScheme`/`FallbackPolicy`.
  - Defines policies `ManagementAuthorizationPolicies.Viewer`, `Operator`, and `Admin` with `.AddAuthenticationSchemes(activeScheme)` when `Mode != Anonymous` (using `ManagementCookie` as the policy scheme in `OpenIdConnect` mode).
- **Create `ManagementSecurityApplicationBuilderExtensions.cs`** (`UseServiceBrokerManagementSecurity(this IApplicationBuilder)`)
  - In `ForwardedHeaders` mode: registers middleware capturing the raw TCP peer `Connection.RemoteIpAddress` into `HttpContext.Items` **before** `app.UseForwardedHeaders(forwardedOptions)`, configuring `KnownProxies.Clear()`, `KnownIPNetworks.Clear()` (`.NET 10` API — not obsolete `KnownNetworks`), only configured trusted IPs/CIDRs, `ForwardLimit = TrustForwardLimit`, and `ForwardedHeaders = XForwardedFor | XForwardedProto`.
  - Calls `app.UseAuthentication()` and `app.UseAuthorization()`.

### 2. CSRF Filter, Audit Filter, Auth Endpoints & Route RBAC (`src/ServiceBroker.Net.Service/Management/`)
- **Create `ManagementCsrfProtectionFilter.cs`** (`IEndpointFilter`)
  - Applies **only** to Cookie-authenticated (`ServiceBrokerManagementCookie`) state-changing requests (`POST`, `PUT`, `PATCH`, `DELETE`).
  - Rejects with `403 Forbidden` `ProblemDetails` + `EventId 6107` + `ServiceBrokerMetrics.RecordAuthorizationDenied("management.csrf", ManagementCookie)` when `Sec-Fetch-Site` is not `same-origin`/`none` (if present), `Origin` does not match request scheme/host/port (if present), or `X-Requested-With` != `ServiceBrokerWebUi`.
- **Create `ManagementAuditEndpointFilter.cs`** (`IEndpointFilter`)
  - Logs `EventId 6106` (`ManagementAuditOperationExecuted`) for mutating management endpoints recording principal, scheme, action/endpoint name, sanitized target (endpoint name / tokenId / messageType — zero payloads/secrets), and outcome status code.
- **Create `ManagementAuthEndpoints.cs`**:
  - `GET /api/v1/auth/me` (`.AllowAnonymous()`, `Cache-Control: no-store`, always returns `200 OK` `ManagementAuthMeDto`; only logs `6104` if credentials were actually presented and failed).
  - `GET /api/v1/auth/login` (`.AllowAnonymous()`, validates `returnUrl` against open redirects, challenges `ServiceBrokerManagementOidc` when in `OpenIdConnect` mode, else returns `404`/`400`).
  - `POST /api/v1/auth/logout` (protected by CSRF filter, signs out `ServiceBrokerManagementCookie`, logs `EventId 6108`, returns `200 OK { signedOut = true }`).
- **Modify [`ManagementApiEndpoints.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs)**:
  - Attach `ManagementCsrfProtectionFilter` and `ManagementAuditEndpointFilter` to the `/api/v1` group.
  - Map `ManagementAuthEndpoints`.
  - Attach `.RequireAuthorization(...)` per route:
    - `Viewer`: `GET /diagnostics/overview`, `GET /topology/script`, `GET /endpoints/{name}/dlq`, `GET /scheduled`, `GET /subscriptions`.
    - `Operator`: `POST /topology/validate`, `POST /endpoints/{name}/dlq/replay`, `DELETE /endpoints/{name}/dlq`, `DELETE /scheduled/{tokenId}`, `DELETE /subscriptions`.
    - `Admin`: `POST /admin/cleanup-dialogs`.
  - Compute `payloadInspectionAuthorized` via `ManagementRoleEvaluator.HasPayloadReader` + `BrokerPrincipalResolver.ResolveForManagement` and pass into `GetOverviewAsync`, `PeekDeadLettersAsync`, and `ListScheduledMessagesAsync`.
- **Modify [`DeadLetterManagementService.cs`](../../../src/ServiceBroker.Net.Service/Management/DeadLetterManagementService.cs)**, **[`ScheduledMessageManagementService.cs`](../../../src/ServiceBroker.Net.Service/Management/ScheduledMessageManagementService.cs)**, and `PipelineDiagnosticsService.cs`:
  - Add clean `bool payloadInspectionAuthorized` parameter/overload enforcing `effectiveInspection = _options.EnablePayloadInspection && payloadInspectionAuthorized` (preserving existing single-call defaults for existing unit tests).

### 3. Host Wiring & Health Probes
- **Modify [`ServiceBrokerHealthCheckExtensions.cs`](../../../src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheckExtensions.cs)** — chain `.AllowAnonymous()` on `/health/live` and `/health/ready`.
- **Modify [`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs)** — call `services.AddServiceBrokerManagementSecurity(previewSecurity.Management.Mode)` using the existing single `previewSecurity` instance (no duplicate `configureSecurity` invocation).
- **Modify [`Program.cs`](../../../src/ServiceBroker.Net.Service/Program.cs)**:
  - Bind/validate `BrokerSecurityOptions` and call `AddServiceBrokerManagementSecurity(securityOptions.Management.Mode)` in the unconfigured `else` branch too (when `ConnectionStrings:ServiceBroker` is absent).
  - Call `app.UseServiceBrokerManagementSecurity()` immediately after `UseServiceBrokerPortIsolation(...)` and before endpoint mappings.
  - Protect `app.MapOpenApi()` with `.RequireAuthorization(ManagementAuthorizationPolicies.Viewer)`.

### 4. Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `ManagementAuthHandlersAndFiltersTests.cs`** covering all 5 auth handlers, `ManagementCsrfProtectionFilter`, `ManagementAuditEndpointFilter`, `ManagementAuthorizationMiddlewareResultHandler`, `ManagementSecurityStartupHostedService` (`6101`/`6102`), open-redirect validation, and payload-inspection RBAC in `DeadLetterManagementService` & `ScheduledMessageManagementService`.
- **Modify `ServiceBrokerAbstractionsUnitTests.cs`** — update hosted-service registration count (`5` -> `6`) to assert `ManagementSecurityStartupHostedService`.

---

## Wave 2 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
