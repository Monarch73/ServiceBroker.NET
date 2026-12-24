# Feature 04 Specification & Execution Plan: gRPC Client Authentication & Per-Endpoint ACLs

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/04-grpc-auth-and-endpoint-acls.md`](../04-grpc-auth-and-endpoint-acls.md)
- **Feature #06 Alignment:** [`docs/fullfeature/06-authenticated-management-and-rbac.md`](../06-authenticated-management-and-rbac.md) (shared credential/JWT option models, SHA-256 constant-time verifier, principal resolution, and non-colliding named auth schemes)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` remains enabled across packable packages to validate package structure, metadata, and TFM integrity.
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #04 operates strictly in the ASP.NET Core / Kestrel / gRPC / Client authentication & authorization layers and requires **zero** SQL Server schema changes (`TopologyModel.CurrentSchemaVersion` remains `2`), zero new DDL or grants, and zero SQL Server version bumps.
- **Wire Protocol:** Zero changes to [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto) (credentials travel over standard HTTP/2 gRPC metadata headers and TLS client certificates).
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `<EnablePackageValidation>true</EnablePackageValidation>`).

---

## 1. Goal & Scope

Protect `ServiceBroker.Net.Service`'s gRPC data plane (`:5001`) with pluggable ASP.NET Core authentication (`None`, `ApiKey`, `JwtBearer`, `MutualTls`), Kestrel TLS/mTLS isolated strictly to `:5001`, fine-grained per-endpoint and per-message-type wildcard ACLs across **every** unary RPC (including Feature #03 scheduling and cancellation) and **every** `ConsumeStream` lifecycle boundary (initial handshake plus atomic `DeliveryAck` downstream sends, publishes, and schedules), and first-class per-call credential hooks in `ServiceBroker.Net.Client`.

### In Scope
- **`ServiceBroker.Net.Abstractions`:**
  - `BrokerAuthenticationException` and `BrokerAuthorizationException` (`ServiceBroker.Net.Exceptions`).
  - `IClientCredentialsProvider` and `BrokerSecurityHeaders` (`ServiceBroker.Net.Security`, zero gRPC/ASP.NET Core dependency).
  - `ConnectedClientStreamDto` evolved cleanly with optional trailing `string? PrincipalId = null` and `string? AuthenticationScheme = null`.
  - `SensitiveDataRedactor` enhanced to scrub `x-sb-api-key`, `x-api-key`, `authorization`, colon-delimited/equals-delimited/JSON header secrets, and `Bearer`/`Basic` JWT tokens, plus `IsSensitiveHeaderName(string?)` (shared with `ManagementHeaderSanitizer`).
  - OpenTelemetry diagnostics tags (`ServiceBrokerAuthScheme`, `ServiceBrokerAuthOutcome`, `ServiceBrokerAclOperation`) and `ServiceBrokerMetrics` counters (`servicebroker.auth.attempts`, `servicebroker.authz.denied`).
- **`ServiceBroker.Net.Service`:**
  - Inbox packages pinned in [`Directory.Packages.props`](../../../Directory.Packages.props): `Microsoft.AspNetCore.Authentication.JwtBearer` and `Microsoft.AspNetCore.Authentication.Certificate` aligned with `.NET 10`.
  - Strongly typed `ServiceBroker:Security:Grpc` options + `BrokerSecurityOptionsValidator` (`ValidateOnStart`), reusing `ApiKeyCredentialOptions` and `JwtBearerSecurityOptions` with Feature #06.
  - Dedicated `ServiceBroker.Net.Service.Security` layer: pure linear-time `GlobPatternMatcher` (zero Regex/ReDoS), `ApiKeyHashVerifier` (`SHA-256` + `CryptographicOperations.FixedTimeEquals`), `EndpointAclEvaluator`, `BrokerAuthorizer`, `BrokerPrincipal`, `BrokerPrincipalResolver`, named ASP.NET Core auth schemes (`ServiceBrokerGrpcApiKey`, `ServiceBrokerGrpcJwtBearer`, `ServiceBrokerGrpcCertificate`), `MutualTlsCertificateValidator`, `GrpcKestrelTlsConfigurator`, and `GrpcSecurityStartupHostedService`.
  - Optional `Action<BrokerSecurityOptions>? configureSecurity = null` parameter on `AddServiceBrokerService(...)`.
  - Kestrel TLS/mTLS applied **only** to the `:5001` gRPC listener; `:5000` control plane (`/health/live`, `/health/ready`, `/`, `/api/v1/*`, `/openapi/v1.json`) stays unaffected.
  - `BrokerAuthorizationInterceptor` (`ServiceBroker.Net.Service.Grpc`) covering all 9 gRPC operations: `RegisterEndpoint`, `Send`, `SendBatch`, `Publish`, `PublishBatch`, `Request` (explicit **and** auto-resolved via `[sb].[Subscriptions]`), `ScheduleMessage`, `CancelScheduledMessage`, and `ConsumeStream` (`ConsumeStreamInit`).
  - In-stream `DeliveryAck` downstream authorization inside `MessageSettlementProcessor.ProcessAckAsync` covering `downstream_sends`, `downstream_publishes`, and `downstream_schedules`, with clean SQL rollback, stream termination (`StatusCode.PermissionDenied`), zero `PoisonMessageGuard` corruption, and zero ACL leakage.
  - Structured audit logs (`ServiceBrokerLogEventIds` `6001`–`6006`), `ConnectedClientStreamDto` principal attribution, and `Principal` column in `WebUi/monitoring.html`.
- **`ServiceBroker.Net.Client`:**
  - `ServiceBrokerClientOptions` fluent API (`UseApiKey`, `UseBearerTokenProvider`, `UseCredentialsProvider`, `UseClientCertificate`, `AllowInsecureCredentials`) and DI registration `IServiceBrokerClientConfigurator.UseCredentialsProvider<TProvider>()`.
  - `GrpcBrokerTransport` per-call `CallCredentials.FromInterceptor` (live token rotation without recreating `GrpcChannel`), HTTPS vs HTTP `UnsafeUseInsecureChannelCallCredentials` guard, `SocketsHttpHandler` client certificate wiring, strict `ConfigureGrpcChannel` precedence, and shared `GrpcRpcExceptionMapper` (`Unauthenticated` -> `BrokerAuthenticationException`, `PermissionDenied` -> `BrokerAuthorizationException`) across unary RPCs and `GrpcBrokerConsumeStream.ReadEventsAsync`.
  - `ConsumeStreamWorker` auth-failure resilience (`Error` logging without secrets, normal exponential backoff on `BrokerAuthenticationException`, `_reconnectMaxDelay` capped backoff on `BrokerAuthorizationException`).
- **Documentation, Tests & Architecture Guards:**
  - Updated `README.md` files (root, `Abstractions`, `Client`, and Outbox credential inheritance note in `EntityFrameworkCore`).
  - Updated `ArchitectureGuardTests`, full unit test coverage, in-process real Kestrel TLS/mTLS/JWT/API-key E2E matrix (zero Docker), and real SQL Server Testcontainers `DeliveryAck` rollback & zero-poison integration tests.

### Out of Scope
- Management REST API / WebUI authentication & RBAC (Feature #06; this plan shares primitives and uses non-colliding auth scheme names so Feature #06 plugs in cleanly).
- Multi-tenant virtual hosts or per-token principal ownership columns on `[sb].[ScheduledMessages]` (Feature #16).
- Wire changes to `protos/servicebroker/v1/broker.proto`.
- SQL Server schema version changes (`TopologyModel.CurrentSchemaVersion` stays `2`).

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (Default Anonymous Compatibility & Startup Warnings):** With `ServiceBroker:Security:Grpc:Mode = None` (default), existing gRPC clients work anonymously with zero configuration changes. Starting outside `Development` in `None` mode emits `Warning` `EventId 6001` (`AnonymousGrpcAuthWarning`). Starting with `ApiKey` or `JwtBearer` without TLS on `:5001` emits `Warning` `EventId 6002` (`InsecureGrpcCredentialsWarning`) when `RequireTls = false`, and **fails startup validation** when `RequireTls = true`.
2. **AC-2 (API Key Authentication & Constant-Time Verification):** In `ApiKey` mode, requests presenting a valid `x-sb-api-key` matching an enabled entry's 64-char hex SHA-256 hash authenticate as that principal (and its configured `Roles`). Verification computes `SHA256.HashData` once and iterates **all** enabled keys using `CryptographicOperations.FixedTimeEquals` over 32-byte digests (no early-exit timing oracle, no plaintext key in config or logs). Missing, disabled, or invalid keys return gRPC `StatusCode.Unauthenticated` (mapped to `BrokerAuthenticationException` on the client).
3. **AC-3 (JWT Bearer Authentication & Live Token Rotation):** In `JwtBearer` mode, standard `Microsoft.AspNetCore.Authentication.JwtBearer` validates signature, issuer, audience, and lifetime, resolving `BrokerPrincipal` from `PrincipalClaimTypes` (default `["client_id", "azp", "sub"]`) plus role/scope claims. Expired, wrong-audience, wrong-issuer, or tampered tokens return `StatusCode.Unauthenticated`. On `ServiceBroker.Net.Client`, `UseBearerTokenProvider` / `IClientCredentialsProvider` refreshes tokens per call via `CallCredentials` without recreating `GrpcChannel`.
4. **AC-4 (Mutual TLS & Dual-Port Listener Isolation):** In `MutualTls` mode, Kestrel configures HTTPS + `ClientCertificateMode.RequireCertificate` **strictly on `:5001`** (`GrpcPort`) and fails startup validation if `Tls` is missing or if `GrpcPort == HttpPort`. Cert-less clients fail TLS handshake; untrusted, expired, or unmapped certs receive `StatusCode.Unauthenticated`; certs matching a `ClientCertificatePrincipalMapping` (by thumbprint, SAN DNS, CN, and/or issuer) authenticate as that principal. Simultaneously, `:5000` serves `/health/live`, `/health/ready`, `/`, and `/api/v1/*` with zero client certificate requirement.
5. **AC-5 (Deny-by-Default & Linear-Time Wildcard ACL Engine):** Once `Mode != None`, authorization is strictly deny-by-default. `GlobPatternMatcher` supports `*` and `?` in linear `O(N + M)` time (zero Regex/ReDoS), case-insensitive for endpoints/principals/roles and ordinal for message type URNs. Policies match by `Principal` (exact or `"*"`) or `Role`, and multiple matching rules combine additively (union).
6. **AC-6 (Unary `Send`, `SendBatch`, `Publish`, `PublishBatch` ACLs):**
   - `Send` and `SendBatch` authorize every message's `EndpointName` against `AllowSend` before opening a SQL transaction (`SendBatch` is all-or-nothing: one denied item blocks the entire batch with `PermissionDenied`).
   - `Publish` and `PublishBatch` resolve effective `MessageTypes` (proto `MessageTypes`, falling back to deserialized `MessageEnvelope.MessageTypes` when empty) and require **ALL** effective polymorphic URNs on every item to match `AllowPublish` before dispatching.
7. **AC-7 (`RegisterEndpoint` & `Request` Auto-Resolution ACLs):**
   - `RegisterEndpoint` authorizes `EndpointName` against `AllowRegisterEndpoint`, or against `AllowConsume` when `ImplicitRegisterEndpointForConsumers = true` (default `true`; configurable to `false` for locked-down provisioning).
   - `Request` with explicit `DestinationEndpoint` authorizes that endpoint against `AllowRequest`. `Request` with empty `DestinationEndpoint` fast-denies if the principal has zero `AllowRequest` rules (preventing subscription probing), otherwise resolves subscriber endpoint(s) via `ISubscriptionRegistry` + `ITopologyStateProvider.TryExtractEndpointName` and authorizes every resolved destination endpoint against `AllowRequest`.
8. **AC-8 (Feature #03 Scheduling & Cancellation ACLs):**
   - `ScheduleMessage` authorizes `ScheduledOperationKind.Send` against `AllowScheduleSend` (endpoint) and `ScheduledOperationKind.Publish` against `AllowSchedulePublish` (**ALL** effective URNs, with envelope fallback).
   - `CancelScheduledMessage` authorizes against `AllowCancelSchedule == true` before validating or executing cancellation.
9. **AC-9 (`ConsumeStream` Handshake ACL):** `BrokerAuthorizationInterceptor` authenticates `ConsumeStream` before reading any frame (`Unauthenticated` on failure), peeks the initial `ConsumeStreamInit` frame via `PreloadedAsyncStreamReader`, and authorizes `init.EndpointName` against `AllowConsume` **before** invoking `BrokerGrpcService.ConsumeStream` (zero SQL workers or `ReceivePipelineState` entries created on denial).
10. **AC-10 (In-Stream `DeliveryAck` Atomic Downstream ACL Denial):** Inside an active `ConsumeStream`, `MessageSettlementProcessor.ProcessAckAsync` authorizes ALL `downstream_sends` (`AllowSend`), ALL `downstream_publishes` (`AllowPublish`, ALL effective URNs with envelope fallback), and ALL `downstream_schedules` (`AllowScheduleSend` / `AllowSchedulePublish` with envelope fallback) against the stream's authenticated `BrokerPrincipal` **before** executing any SQL send, publish, or schedule. On denial:
    - Zero downstream sends, publishes, or schedules execute;
    - The active SQL `RECEIVE` transaction rolls back cleanly (original message stays queued);
    - `PoisonMessageGuard` failure count is **not** incremented (including on sibling workers during teardown);
    - The gRPC `ConsumeStream` terminates cleanly with `StatusCode.PermissionDenied` and a generic safe error message (leaking zero ACL rules/policies);
    - Structured audit logs (`EventId 6005` + `6006`) and `servicebroker.authz.denied` metric are emitted.
11. **AC-11 (Client Credentials, Insecure Guard & `ConfigureGrpcChannel` Precedence):**
    - `ServiceBrokerClientOptions` exposes `UseApiKey`, `UseBearerTokenProvider`, `UseCredentialsProvider`, `UseClientCertificate`, and `AllowInsecureCredentials` (default `false`); `IServiceBrokerClientConfigurator` exposes `UseCredentialsProvider<TProvider>()`.
    - Configuring credentials on `http://` with `AllowInsecureCredentials = false` fails fast with `ServiceBrokerConfigurationException`; setting `AllowInsecureCredentials = true` enables `UnsafeUseInsecureChannelCallCredentials = true` and emits a startup `Warning`.
    - Configuring `ClientCertificate` on `http://` or with a certificate lacking a private key fails fast with `ServiceBrokerConfigurationException`.
    - Custom `ConfigureGrpcChannel` overrides for `Credentials`, `HttpHandler`, or `HttpClient` preserve precedence cleanly (`SocketsHttpHandler` receives `ClientCertificate` if not already present; non-`SocketsHttpHandler` or `HttpClient` is left untouched).
12. **AC-12 (Client Exception Mapping & Consumer Worker Resilience):** `GrpcBrokerTransport` and `GrpcBrokerConsumeStream.ReadEventsAsync` map `StatusCode.Unauthenticated` -> `BrokerAuthenticationException` and `StatusCode.PermissionDenied` -> `BrokerAuthorizationException`. `ConsumeStreamWorker` logs `Error` (never credentials), reconnects with normal exponential backoff on `BrokerAuthenticationException` (enabling automatic recovery after token refresh), and caps backoff at `ReconnectMaxDelay` on `BrokerAuthorizationException` (preventing tight retry storms while preserving `FR-024` non-blocking startup).
13. **AC-13 (Secret Redaction & Zero Leakage):** `SensitiveDataRedactor.ScrubSecrets` redacts `x-sb-api-key`, `x-api-key`, `authorization`, colon-, equals-, and JSON-delimited secrets, and `Bearer`/`Basic` JWT tokens (including dotted segments); `IsSensitiveHeaderName` is shared with `ManagementHeaderSanitizer`. No gRPC error detail, exception message, audit log, health check, or WebUI output ever exposes raw API keys, JWTs, certificate passwords, or internal ACL rules.
14. **AC-14 (Observability, Principal Identity & WebUI):** `ConnectedClientStreamDto` records `PrincipalId` and `AuthenticationScheme`; `WebUi/monitoring.html` renders the `Principal` column escaped via `esc(...)` with strict CSP intact; OpenTelemetry counters `servicebroker.auth.attempts` and `servicebroker.authz.denied` emit bounded-cardinality tags only.
15. **AC-15 (Documentation Completeness):** Root, `Abstractions`, `Client`, and `EntityFrameworkCore` (credential inheritance note) `README.md` files accurately document server auth/TLS/mTLS/ACL configuration, client credential APIs, exception types, and security best practices with LF line endings and zero broken relative links.
16. **AC-16 (Architecture Guards & Packaging):** `ArchitectureGuardTests` enforces the updated acyclic DAG (with `ServiceBroker.Net.Service.Security` cleanly isolated, zero ASP.NET Core/gRPC coupling in `Broker`, zero ASP.NET Core Auth/SQL in `Client`, zero gRPC/ASP.NET Core/SQL in `Abstractions`), and all 5 packable packages pass `dotnet pack --configuration Release --no-build` with `<EnablePackageValidation>true</EnablePackageValidation>` and zero warnings.

---

## 3. Architectural Decisions & Trade-Offs

### D1. Dedicated Named Auth Schemes & Interceptor-Driven `AuthenticateAsync` (Feature #06 Alignment)
- Register gRPC authentication schemes under dedicated prefixed names (`ServiceBrokerGrpcApiKey`, `ServiceBrokerGrpcJwtBearer`, `ServiceBrokerGrpcCertificate`) without setting a global `DefaultChallengeScheme` or global `FallbackPolicy`.
- Configure `JwtBearerOptions` and `CertificateAuthenticationOptions` using `IConfigureNamedOptions<T>` (never calling `BuildServiceProvider()` during DI registration).
- `BrokerAuthorizationInterceptor` invokes `await httpContext.AuthenticateAsync(activeScheme)` directly on gRPC calls.
- **Why:** Returns genuine HTTP/2 gRPC `StatusCode.Unauthenticated` (`grpc-status: 16`) instead of HTTP 401; avoids interfering with `:5000` `/health/live`, `/health/ready`, `/`, `/api/v1/*`, `/openapi/v1.json`; lets Feature #06 register `ServiceBrokerManagement*` schemes in the same host with zero collisions while sharing `ApiKeyCredentialOptions`, `JwtBearerSecurityOptions`, `ApiKeyHashVerifier`, `BrokerPrincipal`, `BrokerPrincipalResolver`, and `SensitiveDataRedactor.IsSensitiveHeaderName`.

### D2. Separate `AllowScheduleSend`, `AllowSchedulePublish`, and `AllowCancelSchedule`
- Model scheduling ACLs on `EndpointAclRule` as `AllowScheduleSend` (endpoint glob patterns), `AllowSchedulePublish` (URN glob patterns), and `AllowCancelSchedule` (`bool`, default `false`).
- **Why:** Mirrors `AllowSend` vs `AllowPublish` and `ScheduledOperationKind.Send` vs `Publish`, preventing `"*"` in a single combined list from granting both endpoint sends and event publishes. Without a schema v3 `OwnerPrincipal` column on `[sb].[ScheduledMessages]`, `CancelScheduledMessage` is gated by explicit `AllowCancelSchedule = true` combined with 128-bit UUIDv7 `TokenId` capability unguessability (per-token ownership can be layered in Feature #16 Multi-Tenancy).

### D3. Polymorphic Publish Security (Require ALL Effective URNs) & Envelope Fallback
- On `Publish`, `PublishBatch`, `ScheduleMessage(Publish)`, and `DeliveryAck.downstream_publishes`, if proto `MessageTypes` is empty, deserialize `EnvelopeJsonUtf8` to inspect `MessageEnvelope.MessageTypes`. Require **every** effective URN in the polymorphic list to match `AllowPublish` / `AllowSchedulePublish`.
- **Why:** `MulticastPublishEndpoint` delivers to every subscriber matching *any* URN in the list; requiring *all* URNs prevents piggybacking an unauthorized URN (e.g., `urn:message:admin:*`) onto an authorized one.

### D4. `ImplicitRegisterEndpointForConsumers = true` Default
- Allows principals with matching `AllowConsume` patterns to call `RegisterEndpoint` for those endpoints without duplicating them in `AllowRegisterEndpoint`. Setting it to `false` enforces separate `AllowRegisterEndpoint` grants for strict provisioning-locked environments.

### D5. Layered Namespace DAG Placement (`ServiceBroker.Net.Service.Security`)
- Place `ServiceBroker.Net.Service.Security` at Layer 2 alongside `Topology` and `Transport`.
- `Broker` depends ONLY on pure domain security types (`BrokerPrincipal`, `BrokerAclOperation`, `IBrokerAuthorizer`) — **zero** `HttpContext`, `Grpc.Core`, or ASP.NET Core auth handler references (enforced by `ArchitectureGuardTests`).
- `ITopologyStateProvider` gains `bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName)` (implemented by `BrokerEngine` delegating to `TopologyModel.TryExtractEndpointSlugFromServiceUri`) so `Grpc` resolves auto-routed `Request` endpoints without adding a `Grpc -> Topology` edge.

### D6. Clean `DeliveryAck` Downstream ACL Denial Unwind Path
1. `MessageSettlementProcessor.ProcessAckAsync` authorizes ALL `DownstreamSends`, `DownstreamPublishes`, and `DownstreamSchedules` **before** executing any SQL send, publish, or schedule. On denial it throws `BrokerAuthorizationException` with a safe generic message.
2. `EndpointReceiveWorker.ProcessApplicationMessageAsync` excludes `BrokerAuthorizationException` from `_poisonGuard.RecordFailure(...)`.
3. `EndpointReceiveWorker.ExecuteReceiveIterationAsync` rolls back the uncommitted SQL transaction cleanly on unwind.
4. `EndpointReceiveWorker.RunAsync` excludes `BrokerAuthorizationException` from `HandleWorkerOutageAsync`, signals `workerContext.SignalAuthFault()` (marking `IsAuthFaulted = true` and cancelling sibling workers so `Abandoned` settlements also skip `_poisonGuard.RecordFailure(...)`), logs `EventId 6006`, and rethrows `BrokerAuthorizationException`.
5. `EndpointReceiveCoordinator.AwaitSessionDrainOrAbortAsync` explicitly awaits `allWorkers` even when `allWorkers.IsCompleted` is already `true` so a faulted `allWorkers` propagates cleanly out of `RunStreamSessionAsync` (after `finally` unregisters the stream and decrements `ActiveGrpcStreams`).
6. `BrokerGrpcService.MapToRpcException` maps `BrokerAuthenticationException` -> `StatusCode.Unauthenticated` and `BrokerAuthorizationException` -> `StatusCode.PermissionDenied`.

### D7. Kestrel `:5001`-Only TLS/mTLS & Windows SChannel PEM Handling
- When `Mode == MutualTls`, Kestrel `:5001` sets `ClientCertificateMode.RequireCertificate` (rejecting cert-less clients at TLS handshake) and sets `httpsOptions.ClientCertificateValidation = static (_, _, _) => true` so `GrpcCertificateOptionsConfigurator` + `MutualTlsCertificateValidator` execute full X.509 chain validation (OS store by default, custom `TrustedCaCertificatePaths`, or explicit thumbprint pinning when `AllowSelfSignedCertificates = true`) and return an auditable gRPC `StatusCode.Unauthenticated`.
- For PEM certificates (`CertificatePath` + `CertificateKeyPath`), `GrpcKestrelTlsConfigurator` loads via `X509Certificate2.CreateFromPemFile` and on Windows re-imports via PKCS#12 bytes (`X509CertificateLoader.LoadPkcs12`) so SChannel accepts the private key.

### D8. `Grpc.Net.Client` `ChannelCredentials` & Lowercase Metadata Keys
- Use `ChannelCredentials.Create(ChannelCredentials.SecureSsl, callCredentials)` for `https://` and `ChannelCredentials.Create(ChannelCredentials.Insecure, callCredentials)` plus `UnsafeUseInsecureChannelCallCredentials = true` for `http://` when `AllowInsecureCredentials == true` (never gRPC C-core `new SslCredentials()`).
- Normalize header keys to lowercase inside `CallCredentials.FromInterceptor` so HTTP/2 gRPC metadata validation always accepts provider-populated headers.

---

## 4. Configuration Schema Example (`ServiceBroker:Security:Grpc`)

```json
{
  "ServiceBroker": {
    "HttpPort": 5000,
    "GrpcPort": 5001,
    "Security": {
      "Grpc": {
        "Mode": "JwtBearer",
        "RequireTls": true,
        "ImplicitRegisterEndpointForConsumers": true,
        "Tls": {
          "CertificatePath": "/certs/broker.pfx",
          "CertificatePassword": ""
        },
        "ApiKeys": [
          {
            "Principal": "billing-worker",
            "KeySha256": "<64-char-hex-sha256>",
            "Roles": ["worker"],
            "Enabled": true
          }
        ],
        "JwtBearer": {
          "Authority": "https://login.example.com",
          "Audience": "servicebroker-api",
          "RequireHttpsMetadata": true,
          "ValidIssuers": ["https://login.example.com"],
          "PrincipalClaimTypes": ["client_id", "azp", "sub"],
          "RoleClaimType": "role",
          "ScopeClaimType": "scope"
        },
        "MutualTls": {
          "TrustedCaCertificatePaths": ["/certs/ca.pem"],
          "AllowSelfSignedCertificates": false,
          "CheckCertificateRevocation": true,
          "ClientCertificateMappings": [
            {
              "Principal": "orders-worker",
              "Thumbprint": "<sha1-or-sha256-hex>",
              "SanDnsName": "orders-worker.internal",
              "Roles": ["consumer"],
              "Enabled": true
            }
          ]
        },
        "Policies": [
          {
            "Principal": "checkout-api",
            "AllowSend": ["orders", "payments-*"],
            "AllowPublish": ["urn:message:orders:*"],
            "AllowConsume": [],
            "AllowRequest": ["orders"],
            "AllowScheduleSend": ["orders"],
            "AllowSchedulePublish": ["urn:message:orders:*"],
            "AllowCancelSchedule": true
          },
          {
            "Principal": "orders-worker",
            "AllowConsume": ["orders"],
            "AllowPublish": ["urn:message:orders:*"]
          }
        ]
      }
    }
  }
}
```

---

## 5. DI Lifetimes, Audit Event IDs & Namespace DAG

### `ServiceBroker.Net.Service` DI Lifetimes
| Service | Lifetime | Namespace |
| :--- | :--- | :--- |
| `IValidateOptions<BrokerSecurityOptions>` (`BrokerSecurityOptionsValidator`) | `Singleton` | `Configuration` |
| `IEndpointAclEvaluator` (`EndpointAclEvaluator`) | `Singleton` | `Security` |
| `IBrokerAuthorizer` (`BrokerAuthorizer`) | `Singleton` | `Security` |
| `BrokerPrincipalResolver` | `Singleton` | `Security` |
| `MutualTlsCertificateValidator` | `Singleton` | `Security` |
| `IConfigureNamedOptions<JwtBearerOptions>` (`GrpcJwtBearerOptionsConfigurator`) | `Singleton` | `Security` |
| `IConfigureNamedOptions<CertificateAuthenticationOptions>` (`GrpcCertificateOptionsConfigurator`) | `Singleton` | `Security` |
| `GrpcApiKeyAuthenticationHandler` | `Transient` (ASP.NET Core handler convention) | `Security` |
| `GrpcSecurityStartupHostedService` (`IHostedService`) | `Singleton` | `Security` |
| `BrokerAuthorizationInterceptor` | `Singleton` | `Grpc` |

### `ServiceBroker.Net.Client` DI Lifetimes
| Service | Lifetime | Namespace |
| :--- | :--- | :--- |
| `IClientCredentialsProvider` (when registered via `UseCredentialsProvider<TProvider>()`) | `Singleton` | Application / `Client.Security` |

### Structured Audit Log Event IDs (`ServiceBrokerLogEventIds`)
| EventId | Constant | Level | Purpose |
| :---: | :--- | :--- | :--- |
| `6001` | `AnonymousGrpcAuthWarning` | `Warning` | `Mode = None` outside `Development` |
| `6002` | `InsecureGrpcCredentialsWarning` | `Warning` | `ApiKey`/`JwtBearer` over cleartext HTTP (`RequireTls = false`) |
| `6003` | `GrpcAuthenticationSucceeded` | `Debug` | Principal authenticated on gRPC RPC/stream |
| `6004` | `GrpcAuthenticationFailed` | `Warning` | Authentication failed (scheme + reason, zero secrets) |
| `6005` | `GrpcAuthorizationDenied` | `Warning` | ACL denied (principal + operation + target, zero ACL rules) |
| `6006` | `GrpcConsumeStreamTerminatedForAuthz` | `Warning` | Active `ConsumeStream` aborted after `DeliveryAck` ACL denial |

### Updated `ServiceBroker.Net.Service` Namespace DAG
```text
Infrastructure -> []
Configuration  -> [Infrastructure]
Security       -> [Infrastructure, Configuration]
Topology       -> [Infrastructure, Configuration]
Transport      -> [Infrastructure, Configuration]
Persistence    -> [Infrastructure, Configuration, Topology, Transport]
Broker         -> [Infrastructure, Configuration, Security, Topology, Transport, Persistence]
Grpc           -> [Broker, Configuration, Infrastructure, Security]
Health         -> [Broker, Configuration, Infrastructure, Persistence, Topology]
Management     -> [Broker, Configuration, Infrastructure, Persistence, Topology, Transport]
WebUi          -> [Configuration]
Root           -> [all]
```

---

## 6. Execution Rules & 7-Wave Breakdown

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–6 MUST run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --filter TestCategory=Unit` (plus markdown/LF checks in Wave 5).
3. **Final Gate & Parallel Dual Review (Wave 7):** Audit XML docs and updated `README.md`s, run Release build + `dotnet pack --configuration Release --no-build` across all 5 packable packages, LF check, full Unit + Kestrel E2E tests (and SQL Server Integration tests when Docker is online), then parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major).
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-abstractions-exceptions-diagnostics-and-redaction.md`](./wave-1-abstractions-exceptions-diagnostics-and-redaction.md) | `dotnet-implementer` (sequential) | `BrokerAuthenticationException`, `BrokerAuthorizationException`, `IClientCredentialsProvider`, `BrokerSecurityHeaders`, `ConnectedClientStreamDto` principal fields, `SensitiveDataRedactor` secret scrubbing + `IsSensitiveHeaderName`, OTel tags/metrics, Wave 1 unit tests. | Format + Build + Pack (`Abstractions`) + Unit |
| **Wave 2** | [`wave-2-security-options-validation-and-acl-engine.md`](./wave-2-security-options-validation-and-acl-engine.md) | `dotnet-implementer` (sequential) | Auth NuGet packages (`Directory.Packages.props`), `EventId` `6001`–`6006`, `ServiceBroker:Security:Grpc` options + validator, `GlobPatternMatcher`, `ApiKeyHashVerifier`, `EndpointAclEvaluator`, `BrokerAuthorizer`, `BrokerPrincipalResolver`, `ManagementHeaderSanitizer` DRY delegation, Wave 2 unit tests. | Format + Build + Unit |
| **Wave 3** | [`wave-3-auth-schemes-kestrel-tls-interceptor-stream-acl-and-webui.md`](./wave-3-auth-schemes-kestrel-tls-interceptor-stream-acl-and-webui.md) | `dotnet-implementer` (sequential) | Named auth handlers (`ApiKey`, `JwtBearer`, `MutualTls`), Kestrel `:5001` TLS/mTLS configurator, startup warnings service, `ITopologyStateProvider.TryExtractEndpointName`, `BrokerAuthorizationInterceptor` (all 9 RPCs), `MessageSettlementProcessor` `DeliveryAck` ACL + rollback + zero-poison unwind, `Program.cs`, `WebUi/monitoring.html`, Wave 3 unit tests. | Format + Build + Unit |
| **Wave 4** | [`wave-4-client-credentials-callcredentials-and-auth-resilience.md`](./wave-4-client-credentials-callcredentials-and-auth-resilience.md) | `dotnet-implementer` (sequential) | `UseApiKey`, `UseBearerTokenProvider`, `UseCredentialsProvider`, `UseCredentialsProvider<TProvider>()`, `UseClientCertificate`, `AllowInsecureCredentials`, `CallCredentials`, `ConfigureGrpcChannel` precedence, `GrpcRpcExceptionMapper`, `ConsumeStreamWorker` auth backoff resilience, Wave 4 unit tests. | Format + Build + Pack (`Client`) + Unit |
| **Wave 5** | [`wave-5-documentation-and-readmes.md`](./wave-5-documentation-and-readmes.md) | `dotnet-implementer` (sequential) | Update root, `Abstractions`, `Client`, and `EntityFrameworkCore` (credential inheritance note) `README.md` files. | LF/Link check + Format + Build |
| **Wave 6** | [`wave-6-security-e2e-sql-integration-and-architecture-guards.md`](./wave-6-security-e2e-sql-integration-and-architecture-guards.md) | `dotnet-implementer` (sequential) | `ArchitectureGuardTests` DAG & isolation updates, in-process real Kestrel HTTP/2 + TLS/mTLS/JWT/API-key E2E matrix (zero Docker), real SQL Server Testcontainers `DeliveryAck` downstream ACL rollback & zero-poison integration tests. | Format + Build + Unit (+ SQL Integration if Docker online) |
| **Wave 7** | [`wave-7-packaging-verification-and-review.md`](./wave-7-packaging-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | XML doc/README audit, Release gate + all-5 `.nupkg` package validation audit, LF check, parallel dual review + up to 3 fix rounds, roadmap status update. | Full Release Gate + Dual `PASS` |
