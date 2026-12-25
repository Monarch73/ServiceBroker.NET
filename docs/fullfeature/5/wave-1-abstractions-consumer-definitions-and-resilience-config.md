# Wave 1 — Abstractions, `ConsumerDefinition<T>` Discovery & Resilience Configuration Contracts

## Goal

Add `CircuitBreakerOpenException` and bounded-cardinality resilience diagnostics in `ServiceBroker.Net.Abstractions`, define `ConsumerDefinition<TConsumer>` discovery with deterministic precedence (`Global < Definition < Explicit`), introduce Kill Switch / Circuit Breaker / Rate Limit configurators and validated immutable policies directly on `IServiceBrokerClientConfigurator` and `IReceiveEndpointConfigurator`, unify exception filtering via a shared `ExceptionFilterMatcher`, and fix DI registration for filters added inside `ConfigureEndpoints()` / `ConsumerDefinition<T>`.

---

## Files to Create / Modify

### 1. `src/ServiceBroker.Net.Abstractions/`
- **Create `Exceptions/CircuitBreakerOpenException.cs`**:
  - `public sealed class CircuitBreakerOpenException : ServiceBrokerException`
  - Properties: `string EndpointName`, `TimeSpan RetryAfter`; constructor `(string endpointName, TimeSpan retryAfter, string? message = null)`.
- **Modify `Diagnostics/ServiceBrokerDiagnostics.cs`**:
  - Add `Tags.ServiceBrokerResilienceState = "servicebroker.resilience.state"`.
  - Add `public static class ResilienceStates` with `Closed = "closed"`, `Open = "open"`, `HalfOpen = "half_open"`.
- **Modify `Diagnostics/ServiceBrokerMetrics.cs`**:
  - Add 4 instruments & helper methods:
    - `RecordKillSwitchStateTransition(string endpointName, string state)` -> `Counter<long>` `"servicebroker.kill_switch.transitions"` (`unit: "{transition}"`)
    - `RecordCircuitBreakerStateTransition(string endpointName, string state)` -> `Counter<long>` `"servicebroker.circuit_breaker.transitions"` (`unit: "{transition}"`)
    - `RecordCircuitBreakerRejected(string endpointName)` -> `Counter<long>` `"servicebroker.circuit_breaker.rejected"` (`unit: "{message}"`)
    - `RecordRateLimitWait(string endpointName, double waitDurationMs)` -> `Histogram<double>` `"servicebroker.rate_limit.wait.duration"` (`unit: "ms"`)

### 2. `src/ServiceBroker.Net.Client/`
- **Modify `ServiceBrokerClientDefaults.cs`**:
  - Add `DefaultKillSwitchActivationThreshold = 10`, `DefaultKillSwitchTripThreshold = 0.15`, `DefaultKillSwitchRestartTimeout = TimeSpan.FromMinutes(1)`, `DefaultKillSwitchTrackingPeriod = TimeSpan.FromMinutes(1)`.
  - Add `DefaultCircuitBreakerActiveThreshold = 5`, `DefaultCircuitBreakerTripThreshold = 0.15`, `DefaultCircuitBreakerResetInterval = TimeSpan.FromMinutes(1)`, `DefaultCircuitBreakerTrackingPeriod = TimeSpan.FromMinutes(1)`.
  - Add `DefaultRateLimitSegmentsPerWindow = 4`.
- **Create `Configuration/ExceptionFilterMatcher.cs`**:
  - Shared DRY `Handle`/`Ignore` evaluator (`Ignore` precedes `Handle`).
  - **Modify `Configuration/RetryPolicyDefinition.cs`**: reuse `ExceptionFilterMatcher`, and add `excludeCircuitBreakerOpenByDefault` behavior so Tier 1 `UseImmediateRetry` skips `CircuitBreakerOpenException` by default (unless explicitly `.Handle<CircuitBreakerOpenException>()`) while Tier 2 `UseDelayedRedelivery` accepts it by default.
- **Create `Configuration/IConsumerDefinition.cs`** and **`Configuration/ConsumerDefinition.cs`** (`ConsumerDefinition<TConsumer>`):
  - `ConsumerType`, `EndpointName` (`protected set`), `ConcurrentMessageLimit` (`protected set`), explicit `IConsumerDefinition.Configure(IReceiveEndpointConfigurator)`, `protected virtual void ConfigureConsumer(IReceiveEndpointConfigurator)`.
- **Create Kill Switch config types (`Configuration/`)**:
  - `IKillSwitchConfigurator.cs`, `KillSwitchConfigurator.cs`, `KillSwitchPolicyDefinition.cs`
  - Methods: `None()`, `SetActivationThreshold(int)`, `SetTripThreshold(double)`, `SetRestartTimeout(TimeSpan)`, `SetTrackingPeriod(TimeSpan)`, `Handle<TException>(predicate?)`, `Ignore<TException>(predicate?)`.
  - Validation: `activationThreshold >= 1`, `tripThreshold` finite in `(0.0, 1.0]`, `restartTimeout > 0`, `trackingPeriod > 0`.
- **Create Circuit Breaker config types (`Configuration/`)**:
  - `ICircuitBreakerConfigurator.cs`, `CircuitBreakerConfigurator.cs`, `CircuitBreakerPolicyDefinition.cs`
  - Properties: `ActiveThreshold`, `TripThreshold`, `ResetInterval`, `TrackingPeriod`; methods: `None()`, `Handle<TException>(predicate?)`, `Ignore<TException>(predicate?)`.
  - Validation: `ActiveThreshold >= 1`, `TripThreshold` finite in `(0.0, 1.0]`, `ResetInterval > 0`, `TrackingPeriod > 0`.
- **Create Rate Limit config types (`Configuration/`)**:
  - `RateLimitAlgorithm.cs` (`FixedWindow = 0`, `SlidingWindow = 1`, `TokenBucket = 2`)
  - `IRateLimitConfigurator.cs`, `RateLimitConfigurator.cs`, `RateLimitPolicyDefinition.cs`
  - Methods: `None()`, `FixedWindow(permitLimit, window)`, `SlidingWindow(permitLimit, window, segmentsPerWindow = 4)`, `TokenBucket(tokenLimit, tokensPerPeriod, replenishmentPeriod)`.
  - Validation: `permitLimit >= 1`, `window > 0`, `segmentsPerWindow >= 1`, `tokenLimit >= 1`, `tokensPerPeriod >= 1`, `replenishmentPeriod > 0`.
- **Modify configurators & snapshots (`Configuration/`)**:
  - `IServiceBrokerClientConfigurator.cs`: add `AddConsumer<TConsumer, TDefinition>()`, `UseKillSwitch(...)`, `UseCircuitBreaker(...)`, `UseRateLimit(int, TimeSpan)`, `UseRateLimit(Action<IRateLimitConfigurator>)`.
  - `IReceiveEndpointConfigurator.cs` & `ReceiveEndpointConfigurator.cs`: add `UseKillSwitch(...)`, `UseCircuitBreaker(...)`, `UseRateLimit(int, TimeSpan)`, `UseRateLimit(Action<IRateLimitConfigurator>)`.
  - `ClientEndpointRegistration.cs`: carry compiled immutable `KillSwitchPolicy`, `CircuitBreakerPolicy`, `RateLimitPolicy` (nullable when disabled / `.None()`).
  - `ServiceBrokerClientConfigurator.cs`:
    - Register explicit definitions via `AddConsumer<TConsumer, TDefinition>()` (overrides scanned definition for `TConsumer`).
    - Scan concrete `IConsumerDefinition` types in `AddConsumers(...)`; throw `ServiceBrokerConfigurationException` on duplicate distinct scanned definitions for the same consumer or missing public parameterless constructor.
    - Track explicit `ReceiveEndpoint` callbacks so matching `ConfigureEndpoints()` definitions execute `definition.Configure(ep)` first and the explicit callback **once after** (`Global < Definition < Explicit`, zero duplicate filters). Skip auto-binding consumers already explicitly bound via `ep.ConfigureConsumer<TConsumer>()`.
    - Validate `EndpointName` and `ConcurrentMessageLimit >= 1`, null callbacks, and apply global defaults unless overridden or opted out via `.None()`.
- **Modify `ServiceBrokerClientServiceCollectionExtensions.cs`**:
  - Fix DI filter registration to collect scoped filter types from `snapshot.GlobalConsumeFilterTypes`, `snapshot.GlobalSendFilterTypes`, `snapshot.GlobalPublishFilterTypes`, and `snapshot.Endpoints.SelectMany(static e => e.EndpointConsumeFilterTypes)`.

### 3. Unit Tests (`src/ServiceBroker.Net.Tests/Unit/`)
- **Create `ConsumerDefinitionTests.cs`**: explicit `AddConsumer<T, TDef>()`, assembly scan, `EndpointName`, `ConcurrentMessageLimit`, filters registered in DI, precedence `Global < Definition < Explicit` with zero duplicate filters, explicit `AddConsumer` overriding scanned definition, duplicate scanned conflict, missing parameterless constructor, invalid `EndpointName`/`ConcurrentMessageLimit`.
- **Create `ResilienceConfigurationValidationTests.cs`**: all defaults, invalid bounds (`<= 0`, `NaN`, `Infinity`, `> 1`, `segmentsPerWindow < 1`, null callbacks), `.None()` global opt-out, `Handle`/`Ignore` precedence, Tier 1 vs Tier 2 `CircuitBreakerOpenException` retry eligibility.

---

## Wave 1 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Pack `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj` in `Release` (`--no-restore -o artifacts/pack-check`), verify `<EnablePackageValidation>true</EnablePackageValidation>`, then delete `artifacts/pack-check`.
5. Run `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
