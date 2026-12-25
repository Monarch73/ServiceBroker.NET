# Wave 5 — Architecture Guards & Real SQL Server E2E Smoke Test

## Goal

Enforce the `ServiceBroker.Net.Client` acyclic layered namespace DAG (including `Resilience` isolation and zero unexpected dependencies) in `ArchitectureGuardTests`, and verify real end-to-end Kill Switch behavior against SQL Server (Testcontainers) + `ServiceBroker.Net.Service` + `ServiceBroker.Net.Client`.

---

## Files to Create / Modify

### 1. Architecture Guards (`src/ServiceBroker.Net.Tests/Unit/`)
- **Modify [`ArchitectureGuardTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs)**:
  - Add `ClientInternalNamespacesHaveZeroCyclesAndRespectLayeredDependencies` enforcing:
    - `Security -> []`
    - `Configuration -> [Security, ServiceBroker.Net.Client]`
    - `Resilience -> [Configuration, ServiceBroker.Net.Client]` (zero `Transport`, `Runtime`, `Health`, or `Extensibility`)
    - `Extensibility -> []`
    - `Transport -> [Configuration, ServiceBroker.Net.Client]`
    - `Runtime -> [Configuration, Extensibility, Resilience, Transport, ServiceBroker.Net.Client]`
    - `Health -> [Configuration, Runtime, ServiceBroker.Net.Client]`
    - `ServiceBroker.Net.Client -> [Configuration, Extensibility, Health, Resilience, Runtime, Security, Transport]`
  - Confirm `ServiceBroker.Net.Client` still has zero `Microsoft.Data.SqlClient`, `EntityFrameworkCore`, `Microsoft.AspNetCore.Authentication`, `System.Threading.RateLimiting`, or `ServiceBroker.Net.Service` references.

### 2. Real SQL Server Testcontainers E2E Smoke Test (`src/ServiceBroker.Net.Tests/Integration/`)
- **Create `ResilienceKillSwitchSqlIntegrationTests.cs`** (`[TestCategory(TestCategories.Integration)]`):
  - Uses `SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct)` + in-process Kestrel `ServiceBroker.Net.Service` + real `AddServiceBrokerClient(...)` configured via `ConsumerDefinition<T>`:
    - `ConcurrencyLimit = 2`
    - `UseKillSwitch(k => k.SetActivationThreshold(2).SetTripThreshold(0.5).SetRestartTimeout(TimeSpan.FromSeconds(2)).SetTrackingPeriod(TimeSpan.FromSeconds(30)))`
  - Enqueues `10` real messages into SQL Server while the consumer throws a simulated downstream outage (`HttpRequestException`).
  - Verifies:
    1. Kill Switch trips after activation threshold (`~2` initial messages fail/dead-letter).
    2. Remaining `~8` messages stay **untouched inside the SQL Server Service Broker queue** (`SELECT COUNT(*) FROM [sb].[q_...]`) with **zero additional dead-letters** in `[sb].[q_..._dlq]` while tripped.
    3. `ServiceBrokerClientHealthCheck` reports `HealthStatus.Degraded` with `endpoint:{name} = "Paused"`.
    4. Flipping downstream to healthy lets the automatic `RestartTimeout` single probe succeed, restoring `HealthStatus.Healthy` and draining all remaining queued SQL messages cleanly with **zero message loss**.

---

## Wave 5 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (includes updated `ArchitectureGuardTests`).
5. When Docker is online, run `dotnet test --no-build --filter FullyQualifiedName~ResilienceKillSwitchSqlIntegrationTests`.
