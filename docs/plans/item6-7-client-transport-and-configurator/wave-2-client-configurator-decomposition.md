# Wave 2: Client `ServiceBrokerClientConfigurator` Decomposition (`ReceiveEndpointConfigurator` & `ClientConfigurationValidator`)

- **Execution Order:** Wave 2 of 3 (Sequential, runs after Wave 1 gate passes).
- **Subagent:** `dotnet-implementer` (`Workspace: "inherit"`).
- **Goal:** Resolve Client Major #7 (`todo3.md` / `todo4.md` Client Major #4) by promoting `ReceiveEndpointConfiguratorImpl` out of [`ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs) (`RCS1060`), extracting validation and consumer scanning into `ClientConfigurationValidator.cs`, and decomposing `BuildSnapshot` (141 lines) into cohesive, pure, non-mutating private helpers.
- **Prerequisites:** Read [`README.md`](./README.md), [`wave-1-client-grpc-transport-decomposition.md`](./wave-1-client-grpc-transport-decomposition.md), and inspect:
  - [`ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs)
  - [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs)
  - [`ClientDuplicationAndConstantsUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ClientDuplicationAndConstantsUnitTests.cs) (`L140–160`)
  - [`Review2ClientFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review2ClientFixesUnitTests.cs) (`L515–561`)

---

## Step 1: Extract `ReceiveEndpointConfigurator.cs` (`Client/Configuration/`)

Create `src/ServiceBroker.Net.Client/Configuration/ReceiveEndpointConfigurator.cs` (`internal sealed class`, `namespace ServiceBroker.Net.Client.Configuration;`, LF endings, `RCS1060`):

1. Promote nested `ReceiveEndpointConfiguratorImpl` to top-level `internal sealed class ReceiveEndpointConfigurator(string endpointName, Action<Type> registerConsumer) : IReceiveEndpointConfigurator`.
2. Preserve all default property values (`DefaultConcurrencyLimit = 1`, `DefaultReceiveBatchSize = 1`, `DefaultReceiveWaitTimeout = 5s`, `EnableNativePoisonMessageHandling = true`, `DefaultPoisonRollbackThreshold = 3`, `UnhandledMessagePolicy = MoveToDeadLetter`, `ExpiredMessagePolicy = Discard`, `ImmediateRetryPolicy = null`, `DelayedRedeliveryPolicy = null`).
3. Preserve `ConfigureConsumer<TConsumer>()`, `UseImmediateRetry`, `UseDelayedRedelivery`, `AddConsumeFilter<TFilter>()`, and `AddConsumerType(Type)`.
4. Add an internal `Clone()` helper creating an independent shallow copy of configuration properties plus new `_consumerTypes` and `_consumeFilterTypes` lists so `BuildSnapshot()` never mutates the caller-configured `ReceiveEndpointConfigurator` instances stored in `_endpoints`.

---

## Step 2: Extract `ClientConfigurationValidator.cs` (`Client/Configuration/`)

Create `src/ServiceBroker.Net.Client/Configuration/ClientConfigurationValidator.cs` (`internal static partial class`, `namespace ServiceBroker.Net.Client.Configuration;`, LF endings, `RCS1060`):

1. Move `EndpointNamePattern` (`const string` at top of class) and `[GeneratedRegex(EndpointNamePattern, RegexOptions.CultureInvariant)] EndpointNameRegex()`.
2. Extract cohesive static validation/reflection methods preserving **exact** validation order and `ServiceBrokerConfigurationException` messages:
   - `ValidateEndpointName(string endpointName)`
   - `ValidateOptions(ServiceBrokerClientOptions options)`:
     - `ServiceAddress is null`, `MaxMessageSizeBytes <= 0`, `MaxBatchPayloadBytes <= 0`, `ShutdownTimeout <= Zero`, `DefaultRequestTimeout <= Zero`, `GrpcKeepAlivePingDelay <= Zero`, `GrpcKeepAlivePingTimeout <= Zero`.
   - `ValidateEndpoint(ReceiveEndpointConfigurator endpoint)`:
     - `ConcurrencyLimit < 1`, `ReceiveBatchSize < 1 || > MaxReceiveBatchSize`, `PoisonRollbackThreshold < 1 || >= SqlServerPoisonRollbackLimit`, `ReceiveWaitTimeout <= Zero`.
   - `GetConsumedMessageTypes(Type consumerType)` (scans closed `IConsumer<>` interfaces).
   - `ValidateAndGetConsumedMessageTypes(Type consumerType)` -> throws `ServiceBrokerConfigurationException` if abstract, interface, or consumes zero `IConsumer<>` interfaces.

---

## Step 3: Refactor `ServiceBrokerClientConfigurator.cs` (`BuildSnapshot` Pure & Shallow)

Update [`ServiceBrokerClientConfigurator.cs`](../../../src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs) (~200–240 lines, no longer `partial`):

1. Delete nested `ReceiveEndpointConfiguratorImpl`, `EndpointNamePattern`, `[GeneratedRegex]`, and `GetConsumedMessageTypes`.
2. Update `_endpoints` dictionary to `Dictionary<string, ReceiveEndpointConfigurator>(StringComparer.OrdinalIgnoreCase)`.
3. Delegate consumer/endpoint validation in `ReceiveEndpoint`, `AddRequestClient`, and `RegisterConsumerType` to `ClientConfigurationValidator`.
4. Update `BuildSnapshot(MessageTypeRegistry registry, IEndpointNameFormatter endpointNameFormatter)`:
   - Add `ArgumentNullException.ThrowIfNull(registry); ArgumentNullException.ThrowIfNull(endpointNameFormatter);`.
   - Decompose into 4 shallow, cohesive private helpers:
     1. `BuildAndValidateOptions()`: allocates `new ServiceBrokerClientOptions()`, applies `_optionCallbacks`, invokes `ClientConfigurationValidator.ValidateOptions(options)`, and resolves blank `ApplicationName` fallback.
     2. `RegisterExplicitMessageTypes(MessageTypeRegistry registry)`: registers `_registeredMessageTypes`.
     3. `ResolveEffectiveEndpoints(IEndpointNameFormatter endpointNameFormatter)`:
        - **Pure / non-mutating fix:** Creates a local working dictionary `effectiveEndpoints` seeded with `e.Clone()` for each explicit endpoint in `_endpoints`.
        - If `_configureEndpointsInvoked`: iterates `_registeredConsumerTypes` not in `explicitlyBoundConsumers`, formats & validates `conventionName`, creates or updates the cloned entry inside `effectiveEndpoints` ONLY — leaving `_endpoints` and stored `ReceiveEndpointConfigurator` instances completely unmodified!
     4. `CompileEndpointRegistration(ReceiveEndpointConfigurator ep, MessageTypeRegistry registry)`: invokes `ClientConfigurationValidator.ValidateEndpoint(ep)`, maps consumer bindings via `ClientConfigurationValidator.GetConsumedMessageTypes`, registers message types in `registry`, and applies `ep.ImmediateRetryPolicy ?? _globalImmediateRetry` and `ep.DelayedRedeliveryPolicy ?? _globalDelayedRedelivery`.
5. Keep `ServiceBrokerClientConfigurator` internal properties and `GetAllFilterTypes()` working identically for [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs). *(Note: also verify `GetAllFilterTypes()` still sees explicit endpoint filters cleanly because explicit endpoints in `_endpoints` were untouched.)*

---

## Step 4: Expand `ClientTransportAndConfiguratorSplitUnitTests.cs`

Expand `src/ServiceBroker.Net.Tests/Unit/ClientTransportAndConfiguratorSplitUnitTests.cs` with Wave 2 tests verifying:
1. **Idempotency & Non-Mutation of `BuildSnapshot`:**
   - Calling `BuildSnapshot(registry1, kebabFormatter)` then `BuildSnapshot(registry2, customPrefixFormatter)` produces distinct convention endpoint names cleanly without retaining endpoints from the first run or mutating existing manual endpoints.
   - Throwing mid-build (e.g., invalid convention name on a second consumer or endpoint bound error) leaves subsequent valid configuration calls unaffected.
2. **Convention Merging:** Unbound consumer matching an explicitly configured `ReceiveEndpoint(conventionName, ...)` merges into that endpoint in the compiled snapshot without overwriting explicit endpoint settings or global retry overrides.
3. **`ClientConfigurationValidator` Bounds Coverage:**
   - `ServiceAddress == null`, `ConcurrencyLimit < 1`, `ReceiveBatchSize < 1` and `> 1_000`, `PoisonRollbackThreshold < 1` and `>= 5`, `ReceiveWaitTimeout <= 0`, invalid endpoint name regex, case-insensitive duplicate `ReceiveEndpoint`, `AddConsumers(Assembly)` filtering, blank `ApplicationName` fallback, and endpoint explicit `.None()` retry policy overriding a non-disabled global retry policy.

---

## Step 5: Wave 2 Verification Gate (Including Package Validation)

Run (after `dotnet restore /p:NuGetAudit=false` if needed):
1. `dotnet format --verify-no-changes --no-restore` -> exit `0`.
2. `dotnet build --no-restore` -> `0 Warning(s), 0 Error(s)`.
3. `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --no-build -o obj/pack-check` and `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --no-build -o obj/pack-check` -> zero package-validation errors (then delete temporary `obj/pack-check` directory).
4. `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal` -> all unit tests pass.
