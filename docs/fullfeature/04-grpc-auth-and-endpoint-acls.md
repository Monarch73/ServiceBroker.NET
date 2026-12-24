# 04 — gRPC Client Authentication & Per-Endpoint ACLs [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented across `Abstractions`, `Client`, and `Service` with dual-port TLS/mTLS, `ApiKey`/`JwtBearer`/`MutualTls`, linear-time glob ACLs (including Feature #03 scheduling & `DeliveryAck` downstream checks), and `WebUi/monitoring.html` principal attribution (see execution plan [`docs/fullfeature/4/`](./4/README.md)). |
| **Priority** | **#4** (`v2.2` Security & Core Parity) |
| **Estimated Adoption Multiplier** | **9 / 10** — Hard production/compliance blocker for regulated enterprises, multi-team clusters, and zero-trust Kubernetes environments where any pod reaching `:5001` must not be allowed to read/write every queue. |
| **Relative Effort** | `M–L` |
| **Target Projects / Packages** | `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service` (optional small interface `IClientCredentialsProvider` in `Client` or `Abstractions` if shared). |
| **Dependencies** | None (shares authentication scheme configuration with [`06-authenticated-management-and-rbac.md`](./06-authenticated-management-and-rbac.md); prerequisite for [`16-multi-tenancy-and-virtual-hosts.md`](./16-multi-tenancy-and-virtual-hosts.md) and [`18-polyglot-client-sdks.md`](./18-polyglot-client-sdks.md)). |
| **Breaking-Change Risk** | Low (defaults to `AllowAnonymous` for backward compatibility, emits a clear startup warning when exposed without auth outside `Development`). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

RabbitMQ ships with user credentials, TLS/mTLS, and regex-based per-vhost/queue `configure`/`write`/`read` permissions out of the box. Today, `ServiceBroker.Net.Service`'s gRPC data plane (`:5001`) accepts any connection without authentication or per-endpoint ACLs.

---

## 2. Architecture & Design

### 2.1 Pluggable ASP.NET Core Authentication on `:5001`
Configure under `ServiceBroker:Security:Grpc`:
- **`None` (default for backwards compatibility)** — emits startup `Warning` (`EventId` in `ServiceBrokerLogEventIds`) outside `Development`.
- **`ApiKey`** — validates `x-sb-api-key` metadata header against SHA-256 hashed keys stored in config (never plaintext in logs/memory comparisons; constant-time `CryptographicOperations.FixedTimeEquals`).
- **`JwtBearer`** — standard `Microsoft.AspNetCore.Authentication.JwtBearer` (OIDC/Entra ID/Keycloak/Auth0), mapping `sub`/`client_id` + role/scope claims.
- **`MutualTls`** — Kestrel client certificate validation (`ClientCertificateMode.RequireCertificate` + thumbprint/SAN/issuer mapping via `Microsoft.AspNetCore.Authentication.Certificate`).

### 2.2 Per-Endpoint ACL Authorization (`BrokerAuthorizationInterceptor`)
A gRPC `Interceptor` enforces fine-grained permissions **before** invoking `BrokerEngine` or opening SQL transactions:
- Operations: `Send`, `Publish`, `Consume`, `Request`, `RegisterEndpoint`, `Schedule` (when Feature `03` lands).
- Wildcard pattern matching on endpoint names and message type URNs (e.g., `orders-*`, `urn:message:orders:*`).
- Denies with standard gRPC `StatusCode.Unauthenticated` or `StatusCode.PermissionDenied` (never leaking ACL rules or secrets in error details).
- Records principal identity on `ConnectedClientStreamDto` (`Management`) and structured audit log events.

### 2.3 Client Credential Hooks (`ServiceBroker.Net.Client`)
- Add `IClientCredentialsProvider` (or `ConfigureGrpcMetadata` / `UseApiKey` / `UseBearerTokenProvider` / `UseClientCertificate` fluent helpers on `ServiceBrokerClientOptions`).
- Apply metadata per call via `Grpc.Core.CallCredentials` (supporting automatic token refresh without recreating `GrpcChannel`).
- Ensure `SensitiveDataRedactor` scrubs `authorization`, `x-sb-api-key`, and bearer tokens everywhere.

---

## 3. Configuration Example

```json
{
  "ServiceBroker": {
    "Security": {
      "Grpc": {
        "Mode": "JwtBearer",
        "Authority": "https://login.example.com",
        "Audience": "servicebroker-api",
        "Policies": [
          {
            "Principal": "checkout-api",
            "AllowSend": ["orders", "payments-*"],
            "AllowPublish": ["urn:message:orders:*"],
            "AllowConsume": [],
            "AllowRequest": ["orders"]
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

## 4. Ordered Implementation Waves

1. **Wave 1 — Security Options, Validation & ACL Evaluator (`Service`):**
   - Add `BrokerSecurityOptions`, `EndpointAclRule`, `BrokerSecurityOptionsValidator` (`Configuration`).
   - Add pure, unit-testable `EndpointAclEvaluator` supporting exact & prefix/glob patterns and deny-by-default once auth is enabled.
2. **Wave 2 — Auth Schemes & gRPC Interceptor (`Service`):**
   - Wire `ApiKey`, `JwtBearer`, and `Certificate` schemes in DI (`Program.cs` / `ServiceBrokerServiceExtensions.cs`) without coupling `Broker` to HTTP/gRPC.
   - Implement `BrokerAuthorizationInterceptor` covering all unary RPCs **and** `ConsumeStream` initial frame (`ConsumeStreamInit.endpoint_name`) + `DeliveryAck.downstream_sends`/`downstream_publishes`!
3. **Wave 3 — Client Credentials API (`Client`):**
   - Add `UseApiKey`, `UseBearerTokenProvider`, and `UseClientCertificate` helpers to `ServiceBrokerClientOptions` / `GrpcBrokerTransport` while preserving `ConfigureGrpcChannel` precedence and `<EnablePackageValidation>true</EnablePackageValidation>`.
4. **Wave 4 — Security Tests & Review:**
   - Unit tests for ACL evaluation, constant-time API key comparison, secret redaction, and `downstream_sends`/`downstream_publishes` authorization checks on `DeliveryAck`.
   - Integration/E2E tests covering valid/invalid API key, expired/wrong-audience JWT, and mTLS cert rejection.

---

## 5. Risks & Guardrails

- **Bypass via `DeliveryAck` Atomic Forwarding:** CRITICAL — `BrokerAuthorizationInterceptor` only sees the outer `ConsumeStream` handshake; therefore `DeliveryAck.downstream_sends` and `downstream_publishes` MUST also be authorized against the authenticated stream principal before executing the SQL transaction.
- **Plaintext Credentials Over HTTP:** Emit a startup warning (or fail-fast when `RequireTls = true`) if `ApiKey` or `JwtBearer` is used without HTTPS/TLS on `:5001`.
- **Constant-Time Key Check & Redaction:** Never log raw API keys, JWTs, or private cert passwords.
- **No Unapproved NuGet Dependencies:** Prefer inbox `Microsoft.AspNetCore.Authentication.JwtBearer` and `Microsoft.AspNetCore.Authentication.Certificate` aligned with `net10.0` in `Directory.Packages.props`.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Wildcard ACL matching, deny-by-default, API key SHA-256 constant-time validation, startup warning on anonymous non-dev mode, `SensitiveDataRedactor` strips `x-sb-api-key` & `Bearer` tokens, `Client` keeps `ConfigureGrpcChannel` precedence. |
| **Integration / E2E** | Authorized `Send`/`Publish`/`Consume`/`Request` succeed; unauthorized endpoint or `DeliveryAck.downstream_sends` returns `PermissionDenied` and rolls back; unauthenticated stream returns `Unauthenticated`; rotating bearer token refreshes cleanly mid-run. |
