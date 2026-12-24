# Wave 1 — Abstractions, Security Exceptions, Diagnostics & Secret Redaction

## Goal

Add zero-dependency public security contracts, typed authentication/authorization exceptions, principal attribution fields on `ConnectedClientStreamDto`, enhanced header/JWT secret redaction, and bounded-cardinality OpenTelemetry auth tags/metrics to `ServiceBroker.Net.Abstractions`.

---

## Files to Create / Modify

### 1. Security Exceptions (`src/ServiceBroker.Net.Abstractions/Exceptions/`)
- **Create `BrokerAuthenticationException.cs`**
  - Namespace: `ServiceBroker.Net.Exceptions`
  - `public sealed class BrokerAuthenticationException : ServiceBrokerException`
  - Constructor: `(string message, Exception? innerException = null) : base(message, innerException)`
  - XML docs explaining gRPC `StatusCode.Unauthenticated` mapping (never include raw secrets or tokens in `message`).
- **Create `BrokerAuthorizationException.cs`**
  - Namespace: `ServiceBroker.Net.Exceptions`
  - `public sealed class BrokerAuthorizationException : ServiceBrokerException`
  - Constructor: `(string message, Exception? innerException = null) : base(message, innerException)`
  - XML docs explaining gRPC `StatusCode.PermissionDenied` mapping (never leak internal ACL rules in `message`).

### 2. Client Credential Contracts (`src/ServiceBroker.Net.Abstractions/Security/`)
- **Create `IClientCredentialsProvider.cs`**
  - Namespace: `ServiceBroker.Net.Security`
  - Zero gRPC, ASP.NET Core, or SQL Server dependencies.
  - Contract:
    ```csharp
    public interface IClientCredentialsProvider
    {
        /// <summary>
        /// Applies per-call authentication metadata headers (for example <c>authorization</c> or <c>x-sb-api-key</c>)
        /// to the outgoing call header dictionary.
        /// </summary>
        ValueTask ApplyCredentialsAsync(
            IDictionary<string, string> headers,
            CancellationToken cancellationToken = default);
    }
    ```
- **Create `BrokerSecurityHeaders.cs`**
  - Namespace: `ServiceBroker.Net.Security`
  - `public static class BrokerSecurityHeaders` with `PascalCase` constants at the top:
    - `public const string ApiKeyHeaderName = "x-sb-api-key";`
    - `public const string ManagementApiKeyHeaderName = "x-api-key";`
    - `public const string AuthorizationHeaderName = "authorization";`
    - `public const string BearerSchemePrefix = "Bearer ";`

### 3. Connected Stream Principal Attribution (`src/ServiceBroker.Net.Abstractions/Management/`)
- **Modify [`ConnectedClientStreamDto.cs`](../../../src/ServiceBroker.Net.Abstractions/Management/ConnectedClientStreamDto.cs)**
  - Append optional trailing positional parameters preserving clean record construction:
    ```csharp
    public sealed record ConnectedClientStreamDto(
        string StreamId,
        string ClientInstanceId,
        string ApplicationName,
        string EndpointName,
        int InitialCredits,
        int ReceiveBatchSize,
        DateTimeOffset ConnectedAtUtc,
        string? PrincipalId = null,
        string? AuthenticationScheme = null);
    ```

### 4. Secret Redaction Enhancement (`src/ServiceBroker.Net.Abstractions/Diagnostics/`)
- **Modify [`SensitiveDataRedactor.cs`](../../../src/ServiceBroker.Net.Abstractions/Diagnostics/SensitiveDataRedactor.cs)**
  - Add `public static bool IsSensitiveHeaderName(string? headerName)` checking exact sensitive names (case-insensitive: `authorization`, `proxy-authorization`, `cookie`, `set-cookie`, `x-sb-api-key`, `x-api-key`, `api-key`, `x-auth-token`, `x-access-token`) plus sensitive substrings (`secret`, `password`, `token`, `api-key`, `apikey`).
  - Extend `ScrubSecrets(string? input)` regexes (`[GeneratedRegex(..., RegexOptions.CultureInvariant)]`) to scrub:
    - `x-sb-api-key`, `x-api-key`, `api-key`, `authorization`, `proxy-authorization` in both `=`-delimited and `:`-delimited header forms (e.g., `x-sb-api-key: my-secret`, `authorization: Bearer eyJ...`);
    - JSON keys matching `X-Sb-Api-Key`, `X-Api-Key`, `Authorization`, etc.;
    - `Bearer` / `Basic` tokens including dotted JWT segments (`[A-Za-z0-9\-._~+/]+=*`).
  - Keep existing SQL password, connection string, and URI `userinfo@` redaction behavior intact.

### 5. OpenTelemetry Diagnostics & Metrics (`src/ServiceBroker.Net.Abstractions/Diagnostics/`)
- **Modify [`ServiceBrokerDiagnostics.cs`](../../../src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs)**
  - Add tag constants to `ServiceBrokerDiagnostics.Tags`:
    - `ServiceBrokerAuthScheme = "servicebroker.auth.scheme"`
    - `ServiceBrokerAuthOutcome = "servicebroker.auth.outcome"`
    - `ServiceBrokerAclOperation = "servicebroker.acl.operation"`
- **Modify [`ServiceBrokerMetrics.cs`](../../../src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs)**
  - Add bounded-cardinality counters (never tag raw `PrincipalId` or dynamic targets):
    - `servicebroker.auth.attempts` (`unit: "{attempt}"`) + `public static void RecordAuthenticationAttempt(string scheme, string outcome)`
    - `servicebroker.authz.denied` (`unit: "{event}"`) + `public static void RecordAuthorizationDenied(string operation, string scheme)`

### 6. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `SecurityAbstractionsAndRedactionTests.cs`** covering:
  - `BrokerAuthenticationException` and `BrokerAuthorizationException` inheritance, message, and inner-exception propagation.
  - `BrokerSecurityHeaders` canonical values (lowercase HTTP/2 safe header names).
  - `ConnectedClientStreamDto` default `null` and populated `PrincipalId` / `AuthenticationScheme`.
  - `SensitiveDataRedactor.IsSensitiveHeaderName` for exact matches, substrings, case-insensitivity, null/empty, and benign headers (`content-type`, `traceparent`).
  - `SensitiveDataRedactor.ScrubSecrets` for `x-sb-api-key: ...`, `x-sb-api-key=...`, `x-api-key: ...`, `authorization: Bearer eyJhbGci...`, JSON `"x-sb-api-key":"..."`, and existing SQL/URI patterns.
  - `ServiceBrokerMetrics.RecordAuthenticationAttempt` and `RecordAuthorizationDenied` via `MeterListener` asserting exact instrument names and bounded tags.

---

## Wave 1 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --configuration Release --no-restore -o artifacts/pack-check`, verify package builds cleanly with `<EnablePackageValidation>true</EnablePackageValidation>`, then delete `artifacts/pack-check`.
5. Run `dotnet test --no-build --filter TestCategory=Unit` (all existing tests including `SecurityAndRedactionMajorUnitTests` plus new Wave 1 tests pass).
