# Wave 6 — Security E2E (In-Process Kestrel), SQL Rollback Integration & Architecture Guards

## Goal

Harden `ArchitectureGuardTests` for the new `ServiceBroker.Net.Service.Security` layer and boundary invariants, run a comprehensive zero-Docker in-process real Kestrel HTTP/2 + TLS/mTLS + JWT + API-key E2E matrix, and verify real SQL Server atomic `DeliveryAck` downstream ACL rollback with zero poison-counter corruption.

---

## Files to Create / Modify

### 1. Architecture Guards (`src/ServiceBroker.Net.Tests/Unit/`)
- **Modify [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs)**
  - Update `ServiceInternalNamespacesRespectLayeredDependencyRules`:
    - Add `[ $"{nsPrefix}.Security" ] = [ $"{nsPrefix}.Infrastructure", $"{nsPrefix}.Configuration" ]`.
    - Allow `Security` from `Broker`, `Grpc`, and root `ServiceBroker.Net.Service`.
  - Add explicit boundary assertions:
    - `ServiceBroker.Net.Service.Broker` source files contain zero `using Microsoft.AspNetCore` or `using Grpc` directives (pure domain security interface dependency only).
    - `ServiceBroker.Net.Client` assembly references zero `Microsoft.AspNetCore.Authentication` assemblies.
    - `ServiceBroker.Net.Abstractions` assembly references zero `Grpc`, `AspNetCore`, or `SqlClient` assemblies (extend existing test).
    - `ServiceBroker.Net.Service.Security` remains free of `Broker`, `Grpc`, `Persistence`, `Topology`, and `Transport` dependencies (enforced by DAG matrix).

### 2. In-Process Real Kestrel HTTP/2 + TLS / mTLS E2E Tests (Zero Docker)
- **Create `src/ServiceBroker.Net.Tests/Unit/GrpcSecurityKestrelE2ETests.cs`** (`[TestCategory(TestCategories.Unit)]`, ephemeral loopback ports `0`, in-memory ephemeral self-signed CA + server + client `X509Certificate2`s, and ephemeral RSA/ECDSA JWT signing keys — zero external dependencies):
  - **`ApiKey` mode:**
    - Valid API key succeeds across `Send`, `Publish`, `Request`, `ScheduleMessage`, `CancelScheduledMessage`, and `ConsumeStream`.
    - Missing, invalid, or disabled API key returns `BrokerAuthenticationException` (`StatusCode.Unauthenticated`).
    - Authenticated principal calling an unauthorized endpoint or message type URN returns `BrokerAuthorizationException` (`StatusCode.PermissionDenied`) with zero ACL rule leakage.
  - **`JwtBearer` mode:**
    - Valid signed JWT authenticates via real `Microsoft.AspNetCore.Authentication.JwtBearer` middleware and resolves principal/roles/scopes.
    - Expired token, wrong audience, wrong issuer, and tampered signature return `BrokerAuthenticationException`.
    - Live bearer token rotation mid-run refreshes cleanly per call via `CallCredentials` without recreating `GrpcChannel`.
  - **`MutualTls` mode on dual independent listeners (`httpPort` + `grpcPort`):**
    - Valid CA-signed mapped client certificate succeeds on gRPC port and populates `ConnectedClientStreamDto.PrincipalId` / `AuthenticationScheme` (plus verifies `monitoring.html` / `/api/v1/diagnostics/overview` surface it).
    - Client without certificate fails TLS handshake.
    - Untrusted CA certificate or trusted-but-unmapped certificate returns `BrokerAuthenticationException`.
    - Simultaneously, HTTP control-plane port serves `/health/live`, `/health/ready`, and `/api/v1/diagnostics/overview` anonymously (`200 OK`) with zero client certificate requirement.
  - **`RequireTls = true`:** rejects cleartext `http://` gRPC calls cleanly.
  - **`ConfigureGrpcChannel` precedence:** verified end-to-end against real Kestrel TLS with custom `SocketsHttpHandler` callback.

### 3. Real SQL Server Testcontainers Integration Test (`[TestCategory(TestCategories.Integration)]`)
- **Create `src/ServiceBroker.Net.Tests/Integration/GrpcSecuritySqlIntegrationTests.cs`**:
  - Provisions real SQL Server Service Broker database using the existing `SqlServerTestFixture` (zero schema change from Schema v2).
  - Runs three atomic `DeliveryAck` downstream ACL denial scenarios against real SQL queues:
    1. **Unauthorized `downstream_sends`:** Consumer receives a real message from `[sb].[q_orders]`, returns `DeliveryAck` with a downstream send to an unauthorized endpoint -> asserts SQL `RECEIVE` rolled back (original message stays in `[sb].[q_orders]`), zero messages enqueued in target queue, `PoisonMessageGuard` failure count stays `0`, stream closes with `BrokerAuthorizationException`.
    2. **Unauthorized `downstream_publishes` (including empty proto `MessageTypes` envelope fallback):** Same rollback, zero published messages, zero poison count, `BrokerAuthorizationException`.
    3. **Unauthorized `downstream_schedules` (Feature #03):** Same rollback, zero rows in `[sb].[ScheduledMessages]`, zero timer dialogs created on `[sb].[q_scheduler]`, zero poison count, `BrokerAuthorizationException`.
  - Follow-up authorized consumer connects with valid ACLs and processes the rolled-back message cleanly on the first attempt.

---

## Wave 6 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --filter TestCategory=Unit` (includes `ArchitectureGuardTests` + `GrpcSecurityKestrelE2ETests`).
5. If Docker is online, run `dotnet test --no-build --filter FullyQualifiedName~GrpcSecuritySqlIntegrationTests`.
