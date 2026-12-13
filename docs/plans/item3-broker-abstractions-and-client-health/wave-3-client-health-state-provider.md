# Wave 3: `ServiceBroker.Net.Client` Health State Provider Extraction

- **Execution Order:** Wave 3 of 4 (runs **sequentially after Wave 2**, before Wave 4).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Waves 1 and 2 must be green. Read [`README.md`](./README.md) and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Goal & Package Validation Guarantee

Decouple `ServiceBrokerClientHealthCheck` from concrete 797-line `ServiceBrokerClientHostedService` by introducing `IEndpointStreamStateProvider` and `EndpointStreamStateTracker` (Option A), removing the concrete `ServiceBrokerClientHostedService` singleton registration from DI.

`ServiceBrokerClientHealthCheck`, `ServiceBrokerClientHostedService`, `EndpointStreamState`, `IEndpointStreamStateProvider`, and `EndpointStreamStateTracker` are all **`internal`**, and `ServiceBrokerClientHealthCheckBuilderExtensions.AddServiceBrokerClientHealthCheck` retains its exact public signature, so `<EnablePackageValidation>true</EnablePackageValidation>` passes with zero breaking public API changes.

---

## Part 1: New `Runtime/` State Provider & Tracker (One Top-Level Type per File)

All files live under `src/ServiceBroker.Net.Client/Runtime/` with file-scoped `namespace ServiceBroker.Net.Client.Runtime;` and LF line endings:

1. **`IEndpointStreamStateProvider.cs`** (`internal interface IEndpointStreamStateProvider`)
   - `EndpointStreamState GetEndpointState(string endpointName);`
   - `IReadOnlyDictionary<string, EndpointStreamState> GetEndpointStates();`

2. **`EndpointStreamStateTracker.cs`** (`internal sealed class EndpointStreamStateTracker : IEndpointStreamStateProvider`)
   - Backed by `ConcurrentDictionary<string, StateCell>(StringComparer.OrdinalIgnoreCase)` with nested `private sealed class StateCell(EndpointStreamState initialState)` using `Volatile.Read`, `Interlocked.Exchange`, and atomic CAS `Interlocked.CompareExchange`.
   - Methods:
     - `public void SetInitialState(string endpointName, EndpointStreamState initialState)`
     - `public EndpointStreamState TransitionState(string endpointName, EndpointStreamState next)` *(if absent—e.g. late pump exit after `Clear()`—returns `EndpointStreamState.Stopped` without resurrecting a zombie entry)*
     - `public bool TryTransitionState(string endpointName, EndpointStreamState expected, EndpointStreamState next)` *(atomic CAS; returns `false` if absent/cleared)*
     - `public void Clear()`
     - `public EndpointStreamState GetEndpointState(string endpointName)` *(returns `EndpointStreamState.Stopped` if absent)*
     - `public IReadOnlyDictionary<string, EndpointStreamState> GetEndpointStates()` *(returns a fresh `Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)` snapshot)*

---

## Part 2: Update `ServiceBrokerClientHostedService`, `Health/`, & DI

1. **`Runtime/ServiceBrokerClientHostedService.cs`:**
   - Inject `EndpointStreamStateTracker stateTracker` (`ArgumentNullException.ThrowIfNull(stateTracker)`).
   - Remove `_state`, `State`, `TransitionState`, and `TryTransitionState` from nested `EndpointStreamSession` so `EndpointStreamStateTracker` is the single source of truth.
   - Update `StartAsync` (`_stateTracker.SetInitialState`), `FinalizeSessionsAsync` (transition each session to `Stopped`, update metrics, then `_stateTracker.Clear()`), `RunEndpointSupervisorAsync` (preserving atomic CAS `_stateTracker.TryTransitionState(endpointName, EndpointStreamState.Reconnecting, EndpointStreamState.Connected)`), and `TransitionAndUpdateMetrics`.
   - Keep thin delegating `GetEndpointState(string)` and `GetEndpointStates()` on `ServiceBrokerClientHostedService` (delegating to `_stateTracker`) so `BlockerRegressionUnitTests` and `Phase5ConcurrencyAndResiliencyUnitTests` continue passing untouched.

2. **`Health/ServiceBrokerClientHealthCheck.cs`:**
   - Replace `ServiceBrokerClientHostedService _hostedService` with `IEndpointStreamStateProvider _stateProvider` (guarding non-null via `ArgumentNullException.ThrowIfNull`).
   - Line 53 calls `_stateProvider.GetEndpointStates()`.

3. **`Health/ServiceBrokerClientHealthCheckBuilderExtensions.cs`:**
   - Resolve `sp.GetRequiredService<IEndpointStreamStateProvider>()` instead of `sp.GetRequiredService<ServiceBrokerClientHostedService>()` (`L34-36`).

4. **`ServiceBrokerClientServiceCollectionExtensions.cs` (`L96-97`):**
   - Replace:
     - `services.AddSingleton<ServiceBrokerClientHostedService>();`
     - `services.AddHostedService(static sp => sp.GetRequiredService<ServiceBrokerClientHostedService>());`
   - With:
     - `services.TryAddSingleton<EndpointStreamStateTracker>();`
     - `services.TryAddSingleton<IEndpointStreamStateProvider>(static sp => sp.GetRequiredService<EndpointStreamStateTracker>());`
     - `services.AddHostedService<ServiceBrokerClientHostedService>();`

---

## Part 3: Update Affected Existing Tests & Add `ClientHealthCheckUnitTests.cs`

1. **Update the 2 affected existing test files (3 lines total):**
   - `Unit/Phase10ObservabilityUnitTests.cs:257, 291`: replace `sp.GetRequiredService<ServiceBrokerClientHostedService>()` with `sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single()`.
   - `Unit/MinorItemsRegressionUnitTests.cs:208`: pass `sp.GetRequiredService<IEndpointStreamStateProvider>()` to `new ServiceBrokerClientHealthCheck(config, stateProvider)`.

2. **Create `src/ServiceBroker.Net.Tests/Unit/ClientHealthCheckUnitTests.cs`** covering:
   - **Isolated `ServiceBrokerClientHealthCheck` behavior with fake `IEndpointStreamStateProvider`** (no `ServiceBrokerClientHostedService`, no transport):
     - Null constructor guards (`config == null`, `stateProvider == null`)
     - Producer-only client (`Endpoints.Count == 0`) -> `Healthy` without querying endpoint states
     - All `Connected` -> `Healthy`; mixed -> `Degraded`; all `Reconnecting` -> `Unhealthy`; all `Stopped`/missing -> `Unhealthy`; mixed `Reconnecting` + `Stopped` -> `Unhealthy`
     - Credential redaction in `ServiceAddress` (`http://user:SuperSecret@broker:5001`)
   - **DI Registration & Decoupling Invariants (`ValidateScopes = true, ValidateOnBuild = true`):**
     - `services.Any(d => d.ServiceType == typeof(ServiceBrokerClientHostedService))` is `false` and `sp.GetService<ServiceBrokerClientHostedService>()` is `null`
     - `sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single()` resolves cleanly, and `sp.GetRequiredService<IEndpointStreamStateProvider>()` resolves to singleton `EndpointStreamStateTracker`
     - Pre-registering a fake `IEndpointStreamStateProvider` overrides `HealthCheckService` without running the hosted service
   - **DIP/ISP Reflection Guard:** `ServiceBrokerClientHealthCheck` constructors and fields contain zero references to `ServiceBrokerClientHostedService` or `IHostedService`, and depend on `IEndpointStreamStateProvider`.
   - **`EndpointStreamStateTracker` unit tests:** case-insensitive lookup, absent -> `Stopped`, `TransitionState` no-zombie after `Clear()`, atomic CAS `TryTransitionState`, defensive snapshot on `GetEndpointStates()`, `Clear()` reset.
   - **`ServiceBrokerClientHealthCheckBuilderExtensions` guard tests:** null `builder` and whitespace `name`.

---

## Verification Gate (End of Wave 3)

1. `dotnet format --verify-no-changes --no-restore`
2. `dotnet build --no-restore` (zero warnings, `<EnablePackageValidation>true</EnablePackageValidation>` passes)
3. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass, including `ClientHealthCheckUnitTests`)
