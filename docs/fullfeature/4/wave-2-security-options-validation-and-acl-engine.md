# Wave 2 — Security Options, Validation & Pure ACL / Crypto Engine

## Goal

Add the `.NET 10` authentication package references, structured audit `EventId` constants, strongly typed `ServiceBroker:Security:Grpc` options and `ValidateOnStart` validator (shared-ready for Feature #06), and the pure, zero-HTTP/gRPC `ServiceBroker.Net.Service.Security` ACL and constant-time API key verification engine.

---

## Files to Create / Modify

### 1. Package Management & Project References
- **Modify [`Directory.Packages.props`](../../../Directory.Packages.props)**
  - Add centralized package versions aligned with `.NET 10`:
    - `Microsoft.AspNetCore.Authentication.JwtBearer` (`10.0.16` or latest available `10.0.x` patch)
    - `Microsoft.AspNetCore.Authentication.Certificate` (`10.0.16` or latest available `10.0.x` patch)
  - Run `dotnet restore` and confirm **zero** `NU1902`/`NU1903` vulnerability warnings under `TreatWarningsAsErrors=true` (pin transitive `Microsoft.IdentityModel.*` / `System.IdentityModel.Tokens.Jwt` in `Directory.Packages.props` only if required to satisfy audit checks).
- **Modify [`src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj`](../../../src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj)**
  - Add `<PackageReference Include="Microsoft.AspNetCore.Authentication.JwtBearer" />`
  - Add `<PackageReference Include="Microsoft.AspNetCore.Authentication.Certificate" />`

### 2. Infrastructure Audit Event IDs & Defaults
- **Modify [`src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`](../../../src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs)**
  - Add non-colliding security audit event IDs:
    - `public const int AnonymousGrpcAuthWarning = 6001;`
    - `public const int InsecureGrpcCredentialsWarning = 6002;`
    - `public const int GrpcAuthenticationSucceeded = 6003;`
    - `public const int GrpcAuthenticationFailed = 6004;`
    - `public const int GrpcAuthorizationDenied = 6005;`
    - `public const int GrpcConsumeStreamTerminatedForAuthz = 6006;`
- **Modify [`src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs`](../../../src/ServiceBroker.Net.Service/Configuration/ServiceBrokerServiceDefaults.cs)**
  - Add `SecuritySectionKey = "ServiceBroker:Security"`, `GrpcSecuritySectionKey = "ServiceBroker:Security:Grpc"`, `Sha256HexLength = 64`, `DefaultJwtRoleClaimType = "role"`, `DefaultJwtScopeClaimType = "scope"`, and `DefaultJwtPrincipalClaimTypes = ["client_id", "azp", "sub"]`.

### 3. Security Configuration Options & Validator (`src/ServiceBroker.Net.Service/Configuration/`)
One top-level type per file (`RCS1060`), single file-scoped namespace `ServiceBroker.Net.Service.Configuration`, full XML docs on all `public` types/properties:
- **Create `GrpcAuthMode.cs`** — `public enum GrpcAuthMode { None = 0, ApiKey = 1, JwtBearer = 2, MutualTls = 3 }`
- **Create `BrokerSecurityOptions.cs`** — root options container with `public GrpcSecurityOptions Grpc { get; set; } = new();` (extensible with Feature #06 `Management` sibling later).
- **Create `GrpcSecurityOptions.cs`**:
  - `GrpcAuthMode Mode { get; set; } = GrpcAuthMode.None;`
  - `bool RequireTls { get; set; }`
  - `bool ImplicitRegisterEndpointForConsumers { get; set; } = true;`
  - `GrpcTlsOptions? Tls { get; set; }`
  - `List<ApiKeyCredentialOptions> ApiKeys { get; set; } = [];`
  - `JwtBearerSecurityOptions? JwtBearer { get; set; }`
  - `MutualTlsSecurityOptions? MutualTls { get; set; }`
  - `List<EndpointAclRule> Policies { get; set; } = [];`
- **Create `GrpcTlsOptions.cs`** — `CertificatePath`, `CertificatePassword`, `CertificateKeyPath`.
- **Create `ApiKeyCredentialOptions.cs`** — `Principal`, `KeySha256`, `List<string> Roles = []`, `bool Enabled = true` (reusable by Feature #06).
- **Create `JwtBearerSecurityOptions.cs`** — `Authority`, `Audience`, `RequireHttpsMetadata = true`, `List<string> ValidIssuers = []`, `List<string> PrincipalClaimTypes = ["client_id", "azp", "sub"]`, `RoleClaimType = "role"`, `ScopeClaimType = "scope"`, `MetadataAddress` (reusable by Feature #06).
- **Create `MutualTlsSecurityOptions.cs`** — `List<string> TrustedCaCertificatePaths = []`, `bool AllowSelfSignedCertificates`, `bool CheckCertificateRevocation = true`, `List<ClientCertificatePrincipalMapping> ClientCertificateMappings = []`.
- **Create `ClientCertificatePrincipalMapping.cs`** — `Principal`, `Thumbprint`, `SubjectCommonName`, `SanDnsName`, `IssuerThumbprint`, `List<string> Roles = []`, `bool Enabled = true`.
- **Create `EndpointAclRule.cs`**:
  - `Principal`, `Role`
  - `List<string> AllowSend = []`
  - `List<string> AllowPublish = []`
  - `List<string> AllowConsume = []`
  - `List<string> AllowRequest = []`
  - `List<string> AllowRegisterEndpoint = []`
  - `List<string> AllowScheduleSend = []`
  - `List<string> AllowSchedulePublish = []`
  - `bool AllowCancelSchedule`
- **Create `BrokerSecurityOptionsValidator.cs`** (`IValidateOptions<BrokerSecurityOptions>`):
  - Rejects undefined `GrpcAuthMode`.
  - Validates `Tls` when supplied (requires `CertificatePath`; rejects missing file paths; if `CertificateKeyPath` is supplied, validates file exists).
  - In `ApiKey` mode: requires >= 1 enabled key, non-empty `Principal`, valid 64-char hex `KeySha256`; rejects `RequireTls == true && Tls is null`.
  - In `JwtBearer` mode: requires `JwtBearer` section, valid `Authority` or `MetadataAddress`, non-empty `Audience`, non-empty `PrincipalClaimTypes`; rejects `RequireTls == true && Tls is null`.
  - In `MutualTls` mode: requires `Tls` with `CertificatePath`, requires `MutualTls` with >= 1 enabled `ClientCertificatePrincipalMapping` (each having non-empty `Principal` and at least one selector: `Thumbprint`, `SubjectCommonName`, or `SanDnsName`), and validates any `TrustedCaCertificatePaths` exist.
  - Validates `Policies` entries (each rule must specify `Principal` or `Role`; never both empty; rejects whitespace-only patterns).
  - Never include raw secrets, certificate passwords, or API key hashes in validation error messages.

### 4. Pure Domain ACL & Crypto Engine (`src/ServiceBroker.Net.Service/Security/`)
Layer 2 (`allowedTargets = [Infrastructure, Configuration]`) — zero references to `Broker`, `Grpc`, `Persistence`, `Topology`, or `Transport`:
- **Create `BrokerAclOperation.cs`** — `internal enum BrokerAclOperation { Send, Publish, Consume, Request, RegisterEndpoint, ScheduleSend, SchedulePublish, CancelSchedule }`
- **Create `BrokerPrincipal.cs`** — `internal sealed record BrokerPrincipal(bool IsAuthenticated, string PrincipalId, string AuthenticationScheme, IReadOnlySet<string> Roles)` with `public static readonly BrokerPrincipal Anonymous`.
- **Create `AclEvaluationResult.cs`** — `internal readonly record struct AclEvaluationResult(bool IsAllowed, string Reason)`.
- **Create `GlobPatternMatcher.cs`** — pure iterative two-pointer `ReadOnlySpan<char>` glob matcher supporting `*` and `?` in linear `O(N + M)` time (zero `Regex`, zero ReDoS risk); exposes `IsMatch(ReadOnlySpan<char> pattern, ReadOnlySpan<char> value, StringComparison comparison)`.
- **Create `ApiKeyHashVerifier.cs`** — parses/validates 64-char hex SHA-256 hashes into 32-byte arrays; `TryVerify(string? rawApiKey, IReadOnlyList<ApiKeyCredentialOptions> configuredKeys, out ApiKeyCredentialOptions? matchedKey)` hashes input UTF-8 bytes once with `SHA256.HashData` and iterates **every** enabled key using `CryptographicOperations.FixedTimeEquals` (no early-exit `break` timing oracle).
- **Create `IEndpointAclEvaluator.cs`** & **Create `EndpointAclEvaluator.cs`**:
  - Deny-by-default once `Mode != None`.
  - When `Mode == None`, returns allowed (`AnonymousMode`).
  - Matches rules by `Principal` (case-insensitive exact or `"*"`) OR `Role` (case-insensitive membership in `principal.Roles`); multiple matching rules combine additively (union).
  - `RegisterEndpoint` matches `AllowRegisterEndpoint`, plus `AllowConsume` when `ImplicitRegisterEndpointForConsumers == true`.
  - `CancelSchedule` checks `AllowCancelSchedule == true` across any matching rule.
  - Endpoints compare with `StringComparison.OrdinalIgnoreCase`; message type URNs compare with `StringComparison.Ordinal`.
  - Exposes `bool HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation)` (used by `Request` auto-resolution fast-deny to avoid subscription probing).
- **Create `IBrokerAuthorizer.cs`** & **Create `BrokerAuthorizer.cs`**:
  - Wraps `IEndpointAclEvaluator`, emits `EventId 6005` (`GrpcAuthorizationDenied`, logging principal + operation + target, zero ACL rules) and `ServiceBrokerMetrics.RecordAuthorizationDenied(operation, scheme)`, and throws `BrokerAuthorizationException("Permission denied for requested broker operation.")`.
  - Methods: `Authorize(BrokerPrincipal principal, BrokerAclOperation operation, string? target)`, `AuthorizeAllMessageTypes(BrokerPrincipal principal, BrokerAclOperation operation, IReadOnlyList<string> messageTypes)`, `HasAnyAllowRule(BrokerPrincipal principal, BrokerAclOperation operation)`.
- **Create `BrokerPrincipalResolver.cs`**:
  - Resolves `BrokerPrincipal` from `ClaimsPrincipal` across `ApiKey`, `JwtBearer` (respecting `PrincipalClaimTypes`, `RoleClaimType`, and space-delimited `ScopeClaimType`), and `MutualTls` claims.

### 5. DRY Reuse in Management Header Sanitizer
- **Modify [`src/ServiceBroker.Net.Service/Management/ManagementHeaderSanitizer.cs`](../../../src/ServiceBroker.Net.Service/Management/ManagementHeaderSanitizer.cs)**
  - Delegate `IsSensitiveHeaderKey(string key)` to `SensitiveDataRedactor.IsSensitiveHeaderName(key) || string.Equals(key, ServiceBrokerHeaders.FaultStackTrace, StringComparison.OrdinalIgnoreCase)`, eliminating duplicated header-name lists.

### 6. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `GrpcSecurityAclAndValidationTests.cs`** covering:
  - `GlobPatternMatcher` (exact, `*`, `?`, multi-star, empty, case sensitivity, and pathological ReDoS input completing instantaneously).
  - `ApiKeyHashVerifier` (valid lowercase/uppercase hex, invalid length/chars, disabled key rejected, unknown key rejected, matches last key cleanly without early exit).
  - `EndpointAclEvaluator` (anonymous `None` mode allows all; deny-by-default in `ApiKey`/`JwtBearer`/`MutualTls`; additive principal + role union; wildcard principal `*`; `ImplicitRegisterEndpointForConsumers` `true` vs `false`; all 8 `BrokerAclOperation` values including `ScheduleSend`, `SchedulePublish`, `CancelSchedule`; `HasAnyAllowRule`).
  - `BrokerAuthorizer` (emits audit warning & metric, throws generic safe message with zero ACL rule leakage).
  - `BrokerPrincipalResolver` (`client_id` -> `azp` -> `sub` precedence, `role` and space-delimited `scope` claim extraction).
  - `BrokerSecurityOptionsValidator` (every invalid combination across `None`/`ApiKey`/`JwtBearer`/`MutualTls`, `RequireTls` without `Tls`, invalid `KeySha256`, empty policy selectors, valid configs).

---

## Wave 2 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --filter TestCategory=Unit` (all tests pass).
