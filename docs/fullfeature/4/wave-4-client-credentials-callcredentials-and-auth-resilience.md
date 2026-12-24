# Wave 4 — Client Credentials, `CallCredentials` & Auth Failure Resilience

## Goal

Add first-class per-call authentication credential hooks, TLS client certificate wiring, insecure-channel fail-fast validation, strict `ConfigureGrpcChannel` precedence, shared gRPC auth exception mapping, and auth-aware `ConsumeStreamWorker` backoff resilience in `ServiceBroker.Net.Client`.

---

## Files to Create / Modify

### 1. Built-In Credential Providers (`src/ServiceBroker.Net.Client/Security/`)
- **Create `StaticApiKeyCredentialsProvider.cs`**
  - Namespace: `ServiceBroker.Net.Client.Security`
  - `internal sealed class StaticApiKeyCredentialsProvider : IClientCredentialsProvider`
  - Validates non-whitespace `apiKey`; sets `headers[BrokerSecurityHeaders.ApiKeyHeaderName] = _apiKey` in `ApplyCredentialsAsync`.
- **Create `DelegateBearerTokenCredentialsProvider.cs`**
  - Namespace: `ServiceBroker.Net.Client.Security`
  - `internal sealed class DelegateBearerTokenCredentialsProvider : IClientCredentialsProvider`
  - Invokes `Func<CancellationToken, ValueTask<string>>` per gRPC call (enabling live token rotation without recreating `GrpcChannel`).
  - Trims and validates the returned token is non-empty (throws `BrokerAuthenticationException` without exposing secret content if empty).
  - Sets `headers[BrokerSecurityHeaders.AuthorizationHeaderName]` to `Bearer <token>` without duplicating the `Bearer ` prefix if already present (case-insensitive check).

### 2. Configuration & Validation (`src/ServiceBroker.Net.Client/Configuration/`)
- **Modify [`ServiceBrokerClientOptions.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptions.cs)**
  - Add properties:
    - `public IClientCredentialsProvider? CredentialsProvider { get; set; }`
    - `public X509Certificate2? ClientCertificate { get; set; }` (XML doc: caller retains ownership; `GrpcBrokerTransport` does **not** dispose it)
    - `public bool AllowInsecureCredentials { get; set; }` (default `false`)
  - Add fluent builder methods returning `this`:
    - `public ServiceBrokerClientOptions UseApiKey(string apiKey)`
    - `public ServiceBrokerClientOptions UseBearerTokenProvider(Func<CancellationToken, ValueTask<string>> tokenProvider)`
    - `public ServiceBrokerClientOptions UseCredentialsProvider(IClientCredentialsProvider provider)`
    - `public ServiceBrokerClientOptions UseClientCertificate(X509Certificate2 certificate)`
- **Modify [`IServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/IServiceBrokerClientConfigurator.cs)**
  - Add:
    ```csharp
    IServiceBrokerClientConfigurator UseCredentialsProvider<TProvider>()
        where TProvider : class, IClientCredentialsProvider;
    ```
- **Modify [`ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs)**
  - Track `public Type? CustomCredentialsProviderType { get; private set; }` and implement `UseCredentialsProvider<TProvider>()`.
  - Pass `hasCredentialsProvider: CustomCredentialsProviderType is not null` to options validation (so `http://` fail-fast validation runs even when the provider is registered via DI).
- **Modify [`ClientConfigurationValidator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ClientConfigurationValidator.cs)**
  - Add overload/parameter validating credentials against `ServiceAddress`:
    - Fail fast with `ServiceBrokerConfigurationException` if `(options.CredentialsProvider is not null || hasDiCredentialsProvider)` and `options.ServiceAddress.Scheme` is `http` (case-insensitive) and `!options.AllowInsecureCredentials`.
    - Fail fast with `ServiceBrokerConfigurationException` if `options.ClientCertificate is not null` and `options.ServiceAddress.Scheme` is not `https` (case-insensitive).
    - Fail fast with `ServiceBrokerConfigurationException` if `options.ClientCertificate is { HasPrivateKey: false }`.

### 3. DI Registration (`src/ServiceBroker.Net.Client/`)
- **Modify [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs)**
  - When `configurator.CustomCredentialsProviderType is { } providerType`, register `services.TryAddSingleton(typeof(IClientCredentialsProvider), providerType);`.
  - Pass `sp.GetService<IClientCredentialsProvider>() ?? sp.GetRequiredService<ServiceBrokerClientOptions>().CredentialsProvider` into `GrpcBrokerTransport`.

### 4. gRPC Transport & Shared Exception Mapping (`src/ServiceBroker.Net.Client/Transport/`)
- **Create `GrpcRpcExceptionMapper.cs`**
  - DRY internal static helper shared by `GrpcBrokerTransport` and `GrpcBrokerConsumeStream`.
  - Maps `RpcException` cleanly (scrubbing `ex.Status.Detail` via `SensitiveDataRedactor.ScrubSecrets`):
    - `StatusCode.Unauthenticated` -> `new BrokerAuthenticationException($"{contextMessage} ({detail})", ex)`
    - `StatusCode.PermissionDenied` -> `new BrokerAuthorizationException($"{contextMessage} ({detail})", ex)`
    - `StatusCode.Unavailable` or `StatusCode.DeadlineExceeded` -> `new BrokerUnavailableException($"{contextMessage} ({detail})", ex)`
    - `StatusCode.InvalidArgument` -> `new ServiceBrokerConfigurationException($"{contextMessage} ({detail})", ex)`
    - `_` -> `new BrokerUnavailableException($"{contextMessage} [gRPC {ex.StatusCode}: {detail}]", ex)`
- **Modify [`GrpcBrokerTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs)**
  - Accept optional `IClientCredentialsProvider? credentialsProvider = null` (falling back to `options.CredentialsProvider`).
  - Build `CallCredentials.FromInterceptor` when a credentials provider is configured:
    - Invoke `await provider.ApplyCredentialsAsync(headers, context.CancellationToken).ConfigureAwait(false)`.
    - Normalize header keys to lowercase (`key.ToLowerInvariant()`) before adding to `Metadata` so HTTP/2 gRPC metadata validation always accepts them.
  - Configure `channelOptions.Credentials` and `UnsafeUseInsecureChannelCallCredentials` strictly using `Grpc.Net.Client` primitives (never gRPC C-core `new SslCredentials()`):
    - `https://` -> `ChannelCredentials.Create(ChannelCredentials.SecureSsl, callCredentials)`
    - `http://` + `AllowInsecureCredentials == true` -> `ChannelCredentials.Create(ChannelCredentials.Insecure, callCredentials)` and `channelOptions.UnsafeUseInsecureChannelCallCredentials = true`
  - Invoke `options.ConfigureGrpcChannel?.Invoke(channelOptions)` preserving full precedence:
    - If callback set `channelOptions.Credentials`, keep the callback's `Credentials`.
    - If callback set `channelOptions.HttpHandler` as a `SocketsHttpHandler` and `options.ClientCertificate is not null`, add the certificate to `SslOptions.ClientCertificates` only if not already present (respecting callback overrides).
    - If callback set a non-`SocketsHttpHandler` or `HttpClient`, leave it untouched.
    - If callback left both `HttpHandler` and `HttpClient` null, construct the default `SocketsHttpHandler` with keep-alive settings and attach `options.ClientCertificate` if configured (never disposing caller-owned `ClientCertificate`).
  - Replace local `TranslateRpcException` with `GrpcRpcExceptionMapper.Translate`.
- **Modify [`GrpcBrokerConsumeStream.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerConsumeStream.cs)**
  - Wrap `_call.ResponseStream.ReadAllAsync(cancellationToken)` so `RpcException` (when not cancelled by caller's `cancellationToken`) is translated via `GrpcRpcExceptionMapper.Translate(ex, "ConsumeStream failed.")`.
  - Ensure `BrokerAuthenticationException` and `BrokerAuthorizationException` propagate cleanly to `ConsumeStreamWorker`.

### 5. Runtime Warnings & Consumer Stream Resilience (`src/ServiceBroker.Net.Client/Runtime/`)
- **Modify [`ServiceBrokerClientHostedService.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs)**
  - Emit a structured `Warning` log on startup when `AllowInsecureCredentials == true` and `ServiceAddress.Scheme` is `http` (zero secrets logged).
- **Modify [`ConsumeStreamWorker.cs`](../../../src/ServiceBroker.Net.Client/Runtime/ConsumeStreamWorker.cs)**
  - Track last failure type on the worker loop:
    - On `BrokerAuthenticationException`: log `Error` (scrubbed, zero credentials), reconnect using normal exponential backoff (`ClientReconnectBackoff.ComputeDelay`) so refreshed/rotated tokens recover automatically.
    - On `BrokerAuthorizationException`: log `Error` (zero ACL assumptions), force next reconnect delay to `_reconnectMaxDelay` to prevent tight audit-log storms while preserving non-blocking startup (`FR-024`) and allowing zero-restart recovery once server ACLs are updated.
  - Ensure `ConnectInitialAsync` catches both exceptions (they inherit `ServiceBrokerException`, not `ServiceBrokerConfigurationException`), logs `Error`, sets initial state to `Reconnecting`, and does not crash host startup.

### 6. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `ClientCredentialsAndAuthResilienceTests.cs`** covering:
  - `StaticApiKeyCredentialsProvider` sets `x-sb-api-key` and rejects whitespace.
  - `DelegateBearerTokenCredentialsProvider` invokes delegate per call, formats `Bearer `, does not double-prefix existing `Bearer `, and rejects empty/whitespace tokens.
  - `ServiceBrokerClientOptions` fluent builders & `ClientConfigurationValidator` fail-fast rules (`http://` + creds with `AllowInsecureCredentials = false`, `http://` + `ClientCertificate`, cert without private key, DI `UseCredentialsProvider<TProvider>()` on `http://`).
  - `ConfigureGrpcChannel` precedence (`Credentials`, `SocketsHttpHandler`, non-`SocketsHttpHandler`, `HttpClient`).
  - `GrpcRpcExceptionMapper` mapping for `Unauthenticated`, `PermissionDenied`, `Unavailable`, `DeadlineExceeded`, `InvalidArgument`, and secret scrubbing.
  - `ConsumeStreamWorker` backoff behavior on `BrokerAuthenticationException` (normal backoff) vs `BrokerAuthorizationException` (`_reconnectMaxDelay` cap) and zero credential leakage in logs.

---

## Wave 4 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --configuration Release --no-restore -o artifacts/pack-check`, confirm `<EnablePackageValidation>true</EnablePackageValidation>` passes with zero warnings, then delete `artifacts/pack-check`.
5. Run `dotnet test --no-build --filter TestCategory=Unit` (all tests pass).
