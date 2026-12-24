# Wave 3 — Auth Schemes, Kestrel `:5001` TLS/mTLS, gRPC Interceptor, In-Stream ACLs & WebUI

## Goal

Wire named ASP.NET Core authentication schemes (`ApiKey`, `JwtBearer`, `MutualTls`), isolate Kestrel TLS/mTLS strictly to the `:5001` gRPC listener, enforce ACLs across all 9 gRPC RPCs and atomic `DeliveryAck` downstream operations (with clean SQL rollback and zero `PoisonMessageGuard` corruption), and surface authenticated principal identity in `ConnectedClientStreamDto` and `WebUi/monitoring.html`.

---

## Files to Create / Modify

### 1. Auth Schemes, Kestrel TLS/mTLS & Startup Service (`src/ServiceBroker.Net.Service/Security/`)
- **Create `BrokerSecuritySchemes.cs`** — prefixed non-colliding scheme constants (leaving room for Feature #06 `ServiceBrokerManagement*` schemes):
  - `public const string GrpcApiKey = "ServiceBrokerGrpcApiKey";`
  - `public const string GrpcJwtBearer = "ServiceBrokerGrpcJwtBearer";`
  - `public const string GrpcCertificate = "ServiceBrokerGrpcCertificate";`
- **Create `GrpcApiKeyAuthenticationOptions.cs`** — `internal sealed class GrpcApiKeyAuthenticationOptions : AuthenticationSchemeOptions`
- **Create `GrpcApiKeyAuthenticationHandler.cs`**
  - Inherits `AuthenticationHandler<GrpcApiKeyAuthenticationOptions>`.
  - Reads `BrokerSecurityHeaders.ApiKeyHeaderName` (`x-sb-api-key`) from `Request.Headers`.
  - Verifies against `IOptions<BrokerSecurityOptions>` via `ApiKeyHashVerifier.TryVerify` (constant-time scan over all enabled keys).
  - On success: returns `AuthenticateResult.Success` with `ClaimsPrincipal` containing `ClaimTypes.NameIdentifier`, `ClaimTypes.Name`, and `ClaimTypes.Role` claims.
  - On missing/invalid/disabled key: returns `AuthenticateResult.Fail(...)` (safe generic reason, zero secrets).
- **Create `MutualTlsCertificateValidator.cs`**
  - Validates `X509Certificate2` chain using OS trust store by default, custom `TrustedCaCertificatePaths` when configured (`X509ChainPolicy.CustomTrustStore` / `TrustMode = CustomRootTrust`), or explicit thumbprint pinning when `AllowSelfSignedCertificates == true`, honoring `CheckCertificateRevocation`.
  - Matches enabled `ClientCertificatePrincipalMapping` entries (`Thumbprint`, `SubjectCommonName`, `SanDnsName`, `IssuerThumbprint`) and returns the matched principal + roles (or failure if unmapped).
- **Create `GrpcJwtBearerOptionsConfigurator.cs`** — `internal sealed class GrpcJwtBearerOptionsConfigurator : IConfigureNamedOptions<JwtBearerOptions>` configuring only `BrokerSecuritySchemes.GrpcJwtBearer` (zero `BuildServiceProvider()` anti-pattern).
- **Create `GrpcCertificateOptionsConfigurator.cs`** — `internal sealed class GrpcCertificateOptionsConfigurator : IConfigureNamedOptions<CertificateAuthenticationOptions>` configuring only `BrokerSecuritySchemes.GrpcCertificate` and delegating `OnCertificateValidated` to `MutualTlsCertificateValidator`.
- **Create `GrpcKestrelTlsConfigurator.cs`**
  - Configures HTTPS on the gRPC `ListenOptions` **only** (never on the HTTP control-plane `:5000` listener).
  - Supports PFX (`CertificatePath` + optional `CertificatePassword`) and PEM (`CertificatePath` + `CertificateKeyPath`). For PEM files on Windows, re-imports via PKCS#12 bytes (`X509CertificateLoader.LoadPkcs12`) so SChannel accepts the private key cleanly.
  - When `Mode == MutualTls`, sets `ClientCertificateMode.RequireCertificate` (rejects cert-less clients at TLS handshake) and sets `ClientCertificateValidation = static (_, _, _) => true` so `GrpcCertificateOptionsConfigurator` + `MutualTlsCertificateValidator` execute full chain/mapping validation and return an auditable gRPC `StatusCode.Unauthenticated`.
- **Create `GrpcSecurityStartupHostedService.cs`** (`IHostedService`)
  - Emits `EventId 6001` (`AnonymousGrpcAuthWarning`) when `Mode == None` outside `Development`.
  - Emits `EventId 6002` (`InsecureGrpcCredentialsWarning`) when `Mode` is `ApiKey`/`JwtBearer`, `Tls is null`, and `RequireTls == false`.
- **Create `GrpcSecurityRegistrationExtensions.cs`**
  - Registers `IEndpointAclEvaluator`, `IBrokerAuthorizer`, `BrokerPrincipalResolver`, `MutualTlsCertificateValidator`, `GrpcSecurityStartupHostedService`, `IConfigureNamedOptions<JwtBearerOptions>`, `IConfigureNamedOptions<CertificateAuthenticationOptions>`, and only the active gRPC auth scheme (without setting a global `DefaultChallengeScheme` or `FallbackPolicy`).

### 2. Broker Layer Pure Domain Integration (`src/ServiceBroker.Net.Service/Broker/`)
Zero `Microsoft.AspNetCore.*` or `Grpc.*` references allowed in `Broker`:
- **Modify [`ITopologyStateProvider.cs`](../../../src/ServiceBroker.Net.Service/Broker/ITopologyStateProvider.cs)** & `BrokerEngine.cs`
  - Add `bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName);`
  - Implement in `BrokerEngine` by delegating to `TopologyModel.TryExtractEndpointSlugFromServiceUri`.
- **Modify [`ConsumeSessionInit.cs`](../../../src/ServiceBroker.Net.Service/Broker/ConsumeSessionInit.cs)**
  - Add trailing `BrokerPrincipal? Principal = null` (resolved cleanly to `BrokerPrincipal.Anonymous` when null).
- **Modify [`ReceiveWorkerContext.cs`](../../../src/ServiceBroker.Net.Service/Broker/ReceiveWorkerContext.cs)**
  - Carry a lightweight shared auth-fault signal (e.g., `Volatile` flag + `Action SignalAuthFault`) so one worker hitting `BrokerAuthorizationException` aborts sibling workers without causing them to increment `PoisonMessageGuard` on `Abandoned` settlements.
- **Modify [`MessageSettlementProcessor.cs`](../../../src/ServiceBroker.Net.Service/Broker/MessageSettlementProcessor.cs)**
  - Inject required `IBrokerAuthorizer authorizer` (and validate non-null).
  - In `ProcessAckAsync`, accept `BrokerPrincipal principal` and authorize **ALL** downstream items **before** executing any SQL send, publish, or schedule:
    1. Every `ack.DownstreamSends` entry against `BrokerAclOperation.Send` (`EndpointName`).
    2. Every `ack.DownstreamPublishes` entry against `BrokerAclOperation.Publish` (`AuthorizeAllMessageTypes`; when proto `MessageTypes.Count == 0`, deserialize `EnvelopeJsonUtf8` via `_serializer.DeserializeEnvelope` to obtain `MessageEnvelope.MessageTypes`).
    3. Every `ack.DownstreamSchedules` entry against `BrokerAclOperation.ScheduleSend` (`EndpointName`) or `BrokerAclOperation.SchedulePublish` (`AuthorizeAllMessageTypes` with envelope fallback).
  - Add `bool suppressPoisonRecording = false` parameter on `ProcessSettlementAsync` / `ProcessExpiredOrAbandoned` so sibling workers aborted during auth-fault teardown skip `_poisonGuard.RecordFailure(...)`.
- **Modify [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs)**
  - In `ProcessApplicationMessageAsync`: catch/exclude `BrokerAuthorizationException` from `_poisonGuard.RecordFailure(...)`.
  - In `RunAsync`: exclude `BrokerAuthorizationException` from `HandleWorkerOutageAsync`, call `workerContext.SignalAuthFault()`, log `EventId 6006` (`GrpcConsumeStreamTerminatedForAuthz`), and rethrow so the uncommitted SQL `RECEIVE` transaction rolls back cleanly.
  - Pass `suppressPoisonRecording: workerContext.IsAuthFaulted` when settling `Abandoned` messages.
- **Modify [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs)**
  - Pass `PrincipalId` and `AuthenticationScheme` from `init.Principal` into `ConnectedClientStreamDto`.
  - Wire `abortCts.Cancel()` into `ReceiveWorkerContext.SignalAuthFault()`.
  - Fix `AwaitSessionDrainOrAbortAsync` to always `await allWorkers` (even when `allWorkers.IsCompleted` is already `true`) so a faulted `BrokerAuthorizationException` propagates out of `RunStreamSessionAsync` cleanly after `finally` unregisters the stream and decrements `ActiveGrpcStreams`.

### 3. gRPC Authorization Interceptor & Stream Plumbing (`src/ServiceBroker.Net.Service/Grpc/`)
- **Create `BrokerPrincipalCallContextExtensions.cs`** — `SetBrokerPrincipal` / `GetBrokerPrincipal` stored in `ServerCallContext.UserState`.
- **Create `PreloadedAsyncStreamReader.cs`** — `internal sealed class PreloadedAsyncStreamReader<T> : IAsyncStreamReader<T>` yielding the already-peeked `ConsumeStreamInit` frame first, then delegating subsequent `MoveNext` calls to the underlying stream.
- **Create `BrokerAuthorizationInterceptor.cs`** (`Grpc.Core.Interceptors.Interceptor`):
  - Overrides `UnaryServerHandler` and `DuplexStreamingServerHandler`.
  - When `Mode != None`:
    - If `RequireTls == true` and `!httpContext.Request.IsHttps`, reject with `StatusCode.Unauthenticated`.
    - Invoke `AuthenticateResult authResult = await httpContext.AuthenticateAsync(activeScheme)` BEFORE reading/validating any payload fields (prevents probing endpoint existence or subscription state).
    - On auth failure: log `EventId 6004`, call `ServiceBrokerMetrics.RecordAuthenticationAttempt(scheme, "failed")`, throw `RpcException(StatusCode.Unauthenticated, "Authentication required.")`.
    - Resolve `BrokerPrincipal`, attach via `context.SetBrokerPrincipal(principal)`, log `EventId 6003` (`Debug`), record `ServiceBrokerMetrics.RecordAuthenticationAttempt(scheme, "succeeded")`.
  - Enforce per-RPC ACLs across **all 9 RPCs** (catching `BrokerAuthorizationException` and throwing `RpcException(StatusCode.PermissionDenied, "Permission denied for requested broker operation.")`):
    1. `RegisterEndpoint` -> `BrokerAclOperation.RegisterEndpoint` (`EndpointName`; evaluator checks `AllowConsume` too when `ImplicitRegisterEndpointForConsumers == true`).
    2. `Send` -> `BrokerAclOperation.Send` (`Message.EndpointName`).
    3. `SendBatch` -> `BrokerAclOperation.Send` on **every** message (all-or-nothing; empty batch passes).
    4. `Publish` -> `BrokerAclOperation.Publish` (`AuthorizeAllMessageTypes` with envelope fallback when proto `MessageTypes` is empty).
    5. `PublishBatch` -> `BrokerAclOperation.Publish` on **every** message (all-or-nothing; empty batch passes).
    6. `Request` -> explicit `DestinationEndpoint` checked against `BrokerAclOperation.Request`; empty `DestinationEndpoint` fast-denies if `!_authorizer.HasAnyAllowRule(principal, BrokerAclOperation.Request)`, otherwise resolves subscriber service URI(s) via `ISubscriptionRegistry` + `ITopologyStateProvider.TryExtractEndpointName` and authorizes every resolved endpoint against `BrokerAclOperation.Request`.
    7. `ScheduleMessage` -> `Send` (`BrokerAclOperation.ScheduleSend`) or `Publish` (`BrokerAclOperation.SchedulePublish`, ALL effective URNs with envelope fallback).
    8. `CancelScheduledMessage` -> `BrokerAclOperation.CancelSchedule`.
    9. `ConsumeStream` -> authenticate before reading any frame; peek first frame via `requestStream.MoveNext`; authorize `init.EndpointName` against `BrokerAclOperation.Consume` BEFORE invoking continuation; wrap `requestStream` in `PreloadedAsyncStreamReader<ConsumeClientFrame>` so `BrokerGrpcService.ConsumeStream` receives the exact initial frame.
- **Modify [`BrokerGrpcService.cs`](../../../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs)**
  - Map `BrokerAuthenticationException` -> `StatusCode.Unauthenticated` and `BrokerAuthorizationException` -> `StatusCode.PermissionDenied` in `MapToRpcException`.
  - Pass `context.GetBrokerPrincipal()` into `GrpcConsumeStreamSession.AcceptAsync(...)`.
- **Modify [`GrpcConsumeStreamSession.cs`](../../../src/ServiceBroker.Net.Service/Grpc/GrpcConsumeStreamSession.cs)**
  - Accept optional `BrokerPrincipal? principal = null` in `AcceptAsync` and store it on `ConsumeSessionInit`.

### 4. Composition Root & Monitoring WebUI
- **Modify [`ServiceBrokerServiceExtensions.cs`](../../../src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs)**
  - Add optional `Action<BrokerSecurityOptions>? configureSecurity = null` parameter to `AddServiceBrokerService(...)`.
  - Bind/validate `BrokerSecurityOptions` via `BrokerSecurityOptionsValidator` (`ValidateOnStart`).
  - Register `BrokerAuthorizationInterceptor` inside `GrpcServiceOptions.Interceptors.Add<BrokerAuthorizationInterceptor>()` and call `services.AddServiceBrokerGrpcSecurity(...)`.
- **Modify [`Program.cs`](../../../src/ServiceBroker.Net.Service/Program.cs)**
  - Bind `ServiceBroker:Security` into `BrokerSecurityOptions`.
  - Fail fast at startup if `Mode == MutualTls` and `grpcPort == httpPort` (dual listener isolation required so `:5000` health/WebUI stay unaffected).
  - Apply `GrpcKestrelTlsConfigurator.Configure(listen, securityOptions.Grpc)` strictly on the `grpcPort` Kestrel listener (and pass `securityOptions` into `AddServiceBrokerService`).
- **Modify [`src/ServiceBroker.Net.Service/WebUi/monitoring.html`](../../../src/ServiceBroker.Net.Service/WebUi/monitoring.html)**
  - Add `<th>Principal</th>` header column to the Connected Clients table.
  - Render `<td class="mono nowrap" title="${esc(c.authenticationScheme || 'None')}">${esc(c.principalId || '(anonymous)')}</td>`.
  - Update empty-state row `colspan="5"` -> `colspan="6"`.
  - Preserve strict CSP (`connect-src 'self'`, zero external scripts/styles).

### 5. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `BrokerAuthorizationInterceptorAndSettlementTests.cs`** covering:
  - All 9 RPCs (`RegisterEndpoint` w/ implicit consumer on/off, `Send`, `SendBatch` partial denial blocks all, `Publish` envelope fallback + ALL-URN check, `PublishBatch`, `Request` explicit + auto-resolved subscription + zero-rules fast deny, `ScheduleMessage` Send/Publish w/ envelope fallback, `CancelScheduledMessage`, `ConsumeStream` peek denied before continuation).
  - `RequireTls = true` rejecting non-HTTPS calls before payload validation.
  - `MessageSettlementProcessor` + `EndpointReceiveWorker` + `EndpointReceiveCoordinator`: `DeliveryAck` denied on `downstream_sends`, `downstream_publishes` (including envelope fallback), and `downstream_schedules` -> zero downstream calls, SQL transaction rollback, `PoisonMessageGuard` failure count = `0` (including sibling worker teardown), `BrokerAuthorizationException` propagated out of `RunStreamSessionAsync`, mapped to `PermissionDenied`, audit logs `6005`/`6006` and metric emitted, zero ACL rules leaked.
  - `monitoring.html` embedded resource check confirming `Principal` column and `colspan="6"` exist with strict CSP intact.

---

## Wave 3 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --filter TestCategory=Unit` (all tests pass).
