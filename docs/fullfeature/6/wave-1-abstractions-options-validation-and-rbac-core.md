# Wave 1 — Abstractions DTOs, Management Security Options, Validation & Pure RBAC Core

## Goal

Add the additive public Management Auth DTOs in `ServiceBroker.Net.Abstractions`, pin `Microsoft.AspNetCore.Authentication.OpenIdConnect` `10.0.16`, define strongly typed `ServiceBroker:Security:Management` options and fail-closed validation rules, and build the pure Layer 2 RBAC, trusted-proxy CIDR matching, and shared JWT helper components in `ServiceBroker.Net.Service.Security`.

---

## Files to Create / Modify

### 1. Package Management & Project References
- **Modify [`Directory.Packages.props`](../../../Directory.Packages.props)**
  - Add `<PackageVersion Include="Microsoft.AspNetCore.Authentication.OpenIdConnect" Version="10.0.16" />` (matching `JwtBearer` and `Certificate` `10.0.16`).
  - Verify `dotnet restore` yields **zero** `NU1902`/`NU1903` warnings under `TreatWarningsAsErrors=true`.
- **Modify [`src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj`](../../../src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj)**
  - Add `<PackageReference Include="Microsoft.AspNetCore.Authentication.OpenIdConnect" />` (no `Version` attribute).

### 2. Public Management Auth DTOs (`src/ServiceBroker.Net.Abstractions/Management/`)
Zero ASP.NET Core, gRPC, or SQL Server dependencies; full XML docs on all public types and parameters:
- **Create `ManagementCapabilitiesDto.cs`**:
  ```csharp
  namespace ServiceBroker.Net.Management;

  public sealed record ManagementCapabilitiesDto(
      bool CanView,
      bool CanExportTopologyScript,
      bool CanValidateTopology,
      bool CanReplayDlq,
      bool CanPurgeDlq,
      bool CanCancelScheduled,
      bool CanDeleteSubscriptions,
      bool CanCleanupDialogs,
      bool CanInspectPayloads);
  ```
- **Create `ManagementAuthMeDto.cs`**:
  ```csharp
  namespace ServiceBroker.Net.Management;

  public sealed record ManagementAuthMeDto(
      bool IsAuthenticated,
      string AuthMode,
      string? Principal,
      string? AuthenticationScheme,
      IReadOnlyList<string> Roles,
      ManagementCapabilitiesDto Capabilities,
      string? LoginUrl = null,
      string? LogoutUrl = null);
  ```

### 3. Audit Event IDs & Defaults
- **Modify [`src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs)**
  - Add `6101`–`6108`:
    - `AnonymousManagementAuthWarning = 6101`
    - `InsecureManagementAuthWarning = 6102`
    - `ManagementAuthenticationSucceeded = 6103`
    - `ManagementAuthenticationFailed = 6104`
    - `ManagementAuthorizationDenied = 6105`
    - `ManagementAuditOperationExecuted = 6106`
    - `ManagementCsrfRejected = 6107`
    - `ManagementSessionSignedOut = 6108`
- **Modify [`src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs)**
  - Add `ManagementSecuritySectionKey = "ServiceBroker:Security:Management"`, default OIDC/Cookie/ForwardedHeaders constants (e.g., `DefaultManagementCookieName = ".ServiceBroker.Management"`, `DefaultManagementCookieExpiration = TimeSpan.FromHours(8)`, `DefaultOidcCallbackPath = "/api/v1/auth/signin-oidc"`, `DefaultOidcSignedOutCallbackPath = "/api/v1/auth/signout-callback-oidc"`, `DefaultForwardedUserHeaderName = "X-Forwarded-User"`, `DefaultForwardedRolesHeaderName = "X-Forwarded-Roles"`, `DefaultTrustForwardLimit = 1`, `MaxTrustForwardLimit = 10`, `ManagementCsrfHeaderName = "X-Requested-With"`, `ManagementCsrfHeaderValue = "ServiceBrokerWebUi"`), and default role name lists (`["viewer"]`, `["operator"]`, `["admin"]`, `["payload-reader", "payloadreader"]`).

### 4. Management Security Options & Validation (`src/ServiceBroker.Net.Service/Configuration/`)
One top-level type per file (`RCS1060`), single file-scoped namespace `ServiceBroker.Net.Service.Configuration`:
- **Create `ManagementAuthMode.cs`** — `public enum ManagementAuthMode { Anonymous = 0, ApiKey = 1, JwtBearer = 2, OpenIdConnect = 3, ForwardedHeaders = 4 }`
- **Create `ManagementRoleMappingOptions.cs`** — `ViewerRoles`, `OperatorRoles`, `AdminRoles`, `PayloadReaderRoles`
- **Create `OpenIdConnectSecurityOptions.cs`** — `Authority`, `ClientId`, `ClientSecret`, `RequireHttpsMetadata = true`, `CallbackPath`, `SignedOutCallbackPath`, `Scopes = ["openid", "profile"]`, `PrincipalClaimTypes = ["preferred_username", "email", "name", "sub"]`, `RoleClaimType = "role"`, `ScopeClaimType = "scope"`, `GetClaimsFromUserInfoEndpoint = true`, `CookieName`, `CookieExpiration = 08:00:00`, `SlidingExpiration = true`, `MetadataAddress`
- **Create `ForwardedHeadersSecurityOptions.cs`** — `UserHeaderName = "X-Forwarded-User"`, `RolesHeaderName = "X-Forwarded-Roles"`, `RoleDelimiters = [",", ";", " "]`, `TrustedProxies = []`, `TrustedNetworks = []`, `TrustForwardLimit = 1`, `RequireHttpsForwardedProto = true`
- **Create `ManagementSecurityOptions.cs`** — `Mode = Anonymous`, `Roles`, `ApiKeys`, `JwtBearer`, `OpenIdConnect`, `ForwardedHeaders`
- **Modify [`BrokerSecurityOptions.cs`](../../../src/ServiceBroker.Net.Service/Configuration/BrokerSecurityOptions.cs)** — add `public ManagementSecurityOptions Management { get; set; } = new();`
- **Modify [`BrokerSecurityOptionsValidator.cs`](../../../src/ServiceBroker.Net.Service/Configuration/BrokerSecurityOptionsValidator.cs)**:
  - Validate `options.Management` for all 5 modes (extract shared `ValidateApiKeys` and `ValidateJwtBearer` helpers reused by both `Grpc` and `Management`).
  - `OpenIdConnect`: requires valid `Authority` or `MetadataAddress`, non-empty `ClientId`, leading-`/` `CallbackPath` & `SignedOutCallbackPath`, positive `CookieExpiration`, non-empty `CookieName`, non-empty `PrincipalClaimTypes`.
  - `ForwardedHeaders`: fail-closed — requires >= 1 valid entry in `TrustedProxies` or `TrustedNetworks`; validates every IP with `IPAddress.TryParse` and CIDR with `IPNetwork.TryParse`; **explicitly rejects** catch-all CIDRs (`0.0.0.0/0`, `::/0`); validates `TrustForwardLimit` in `[1, 10]`; requires non-empty `UserHeaderName` and `RoleDelimiters`.
  - `Roles`: requires non-empty role mappings with no blank entries.
  - Never include raw secrets, passwords, client secrets, or key hashes in validation errors.
- **Modify [`ManagementOptionsValidator.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ManagementOptionsValidator.cs)** — ensure `EnablePayloadInspection` wording aligns cleanly with opt-in RBAC.

### 5. Pure Security Core & DRY Helpers (`src/ServiceBroker.Net.Service/Security/`)
Layer 2 (`allowedTargets = [Infrastructure, Configuration]`):
- **Modify [`BrokerSecuritySchemes.cs`](../../../src/ServiceBroker.Net.Service/Security/BrokerSecuritySchemes.cs)** — add `ManagementApiKey = "ServiceBrokerManagementApiKey"`, `ManagementJwtBearer = "ServiceBrokerManagementJwtBearer"`, `ManagementCookie = "ServiceBrokerManagementCookie"`, `ManagementOidc = "ServiceBrokerManagementOidc"`, `ManagementForwardedHeaders = "ServiceBrokerManagementForwardedHeaders"`, and `ResolveManagementScheme(ManagementAuthMode mode)`.
- **Create `ManagementAuthorizationPolicies.cs`** — `Viewer = "ServiceBrokerManagementViewer"`, `Operator = "ServiceBrokerManagementOperator"`, `Admin = "ServiceBrokerManagementAdmin"`.
- **Create `ManagementRoleTier.cs`** — `internal enum ManagementRoleTier { Viewer = 0, Operator = 1, Admin = 2 }`.
- **Create `ManagementRoleEvaluator.cs`** — hierarchical evaluation (`HasViewer`, `HasOperator`, `HasAdmin`, `HasPayloadReader`, `HasTier(principal, tier)`) plus `BuildCapabilities(principal, ManagementOptions, ManagementAuthMode)` applying `ReadOnlyMode`, `AllowAdministrativeDialogCleanup`, and `EnablePayloadInspection` overrides cleanly.
- **Create `TrustedProxyMatcher.cs`** — matches peer `IPAddress` (normalizing IPv4-mapped IPv6 via `MapToIPv4()`) against configured `TrustedProxies` and `TrustedNetworks` (`IPNetwork`).
- **Create `JwtBearerOptionsHelper.cs`** — DRY internal helper applying `Authority`, `MetadataAddress`, `Audience`, `RequireHttpsMetadata`, `ValidIssuers`, and claim-type defaults to `JwtBearerOptions`.
- **Modify [`GrpcJwtBearerOptionsConfigurator.cs`](../../../src/ServiceBroker.Net.Service/Security/GrpcJwtBearerOptionsConfigurator.cs)** — delegate shared configuration to `JwtBearerOptionsHelper.Apply`.
- **Modify [`BrokerPrincipalResolver.cs`](../../../src/ServiceBroker.Net.Service/Security/BrokerPrincipalResolver.cs)** — add `ResolveForManagement(ClaimsPrincipal?, string? fallbackScheme = null)` (supporting `JwtBearer` and `OpenIdConnect` claim types) and `ResolveForGrpc(...)` while preserving `Resolve(...)`.

### 6. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `ManagementSecurityCoreTests.cs`** covering:
  - `BrokerSecurityOptionsValidator` matrix across all 5 modes (empty proxy list rejected, `0.0.0.0/0` & `::/0` rejected, malformed IP/CIDR rejected, OIDC missing `ClientId`/bad path/zero expiration rejected, invalid API key SHA-256 rejected, zero secrets leaked).
  - `ManagementRoleEvaluator` hierarchy (`Admin` implies `Operator` & `Viewer`; `Operator` implies `Viewer`; custom IdP role mappings; `PayloadReader` standalone vs `Admin`; `ReadOnlyMode`/`AllowAdministrativeDialogCleanup`/`EnablePayloadInspection` capability matrix).
  - `TrustedProxyMatcher` (exact IPv4/IPv6, CIDR membership/non-membership, IPv4-mapped IPv6 normalization, null/unmatched rejection).
  - `BrokerPrincipalResolver.ResolveForManagement` (`JwtBearer` and `OpenIdConnect` claim precedence, roles, space-delimited scopes).
  - `ManagementAuthMeDto` / `ManagementCapabilitiesDto` construction and defaults.

---

## Wave 1 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet restore` (confirm zero `NU1902`/`NU1903` warnings).
3. Run `dotnet format --verify-no-changes --no-restore`.
4. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Pack `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj` in `Release` (`--no-restore -o artifacts/pack-check`), verify `<EnablePackageValidation>true</EnablePackageValidation>`, then delete `artifacts/pack-check`.
6. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
