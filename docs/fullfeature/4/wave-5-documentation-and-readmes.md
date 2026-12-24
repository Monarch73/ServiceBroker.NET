# Wave 5 — Documentation & `README.md` Updates

## Goal

Update repository and NuGet package `README.md` files to document Feature #04 (`ServiceBroker:Security:Grpc`, TLS/mTLS dual-port isolation, per-endpoint wildcard ACLs, Feature #03 scheduling ACLs, client credential APIs, exception types, and secret redaction) with pure LF line endings and zero broken relative links.

---

## `README.md` Files to Update

1. **`README.md` (repository root):**
   - Add **gRPC Client Authentication & Per-Endpoint ACLs** to Core Technical Capabilities (covering `None`, `ApiKey`, `JwtBearer`, `MutualTls`, linear-time glob ACLs, Feature #03 scheduling/cancellation ACLs, and atomic `DeliveryAck` downstream ACL enforcement).
   - Add a concise **Securing the gRPC Data Plane** section showing:
     - `ServiceBroker:Security:Grpc` JSON snippet (highlighting `Mode`, `RequireTls`, `ImplicitRegisterEndpointForConsumers`, `Policies` including `AllowScheduleSend`/`AllowSchedulePublish`/`AllowCancelSchedule`);
     - Dual-port Kubernetes guidance (`:5000` control plane anonymous `/health/live` & `/health/ready` vs `:5001` TLS/mTLS gRPC data plane — noting `MutualTls` requires separate ports);
     - Client quickstart snippet showing `UseApiKey`, `UseBearerTokenProvider`, and `UseClientCertificate`.
   - Note that `Mode = None` remains the default for backward compatibility and emits a startup `Warning` outside `Development`.
2. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Document `IClientCredentialsProvider`, `BrokerSecurityHeaders`, `BrokerAuthenticationException`, `BrokerAuthorizationException`, updated `ConnectedClientStreamDto` (`PrincipalId`, `AuthenticationScheme`), `SensitiveDataRedactor.IsSensitiveHeaderName` & enhanced header/JWT scrubbing, and new OpenTelemetry auth tags/metrics (`servicebroker.auth.attempts`, `servicebroker.authz.denied`).
3. **`src/ServiceBroker.Net.Client/README.md`:**
   - Add a **Client Authentication & mTLS** section documenting:
     - `ServiceBrokerClientOptions.UseApiKey`, `UseBearerTokenProvider` (live per-call token rotation without recreating `GrpcChannel`), `UseCredentialsProvider`, `UseClientCertificate` (caller-owned cert lifecycle), and `AllowInsecureCredentials` (default `false`; required for `http://` + credentials with startup warning);
     - DI registration `IServiceBrokerClientConfigurator.UseCredentialsProvider<TProvider>()` (`Singleton`);
     - `ConfigureGrpcChannel` precedence rules (custom `Credentials`, `SocketsHttpHandler`, non-`SocketsHttpHandler`, `HttpClient`);
     - Exception mapping (`BrokerAuthenticationException` for `Unauthenticated`, `BrokerAuthorizationException` for `PermissionDenied`) and `ConsumeStreamWorker` reconnect backoff behavior.
4. **`src/ServiceBroker.Net.EntityFrameworkCore/README.md`:**
   - Add a brief note under Delivery / Transport confirming that `OutboxDeliveryService` automatically inherits the configured `ServiceBroker.Net.Client` gRPC credentials (`UseApiKey`, `UseBearerTokenProvider`, `UseCredentialsProvider`, `UseClientCertificate`).
5. **Leave unchanged:**
   - `src/ServiceBroker.Net.Testing/README.md`
   - `src/ServiceBroker.Net.Outbox.Abstractions/README.md`
   - `src/ServiceBroker.Net.TestBench/README.md`

---

## Wave 5 Gate

1. Verify all 4 updated `README.md` files are UTF-8 without BOM, use LF line endings (`HasCrlf=False`, `EndsWithLf=True`), have zero trailing whitespace lines, and have zero broken relative markdown links.
2. Run sequentially:
   - `dotnet --version` (confirm `10.x`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
