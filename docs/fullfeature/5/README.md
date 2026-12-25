# Feature 05 Specification & Execution Plan: Circuit Breaker, Kill Switch, Rate Limiting & `ConsumerDefinition<T>`

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/05-resilience-kill-switch-and-rate-limiting.md`](../05-resilience-kill-switch-and-rate-limiting.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` remains enabled across all 5 packable packages (verified: no `<PackageValidationBaselineVersion>` is configured in `Directory.Build.props` or any `.csproj`).
- **SQL Server Support Policy:** Support for SQL Server 2019/2022 may be dropped whenever a feature requires newer SQL Server capabilities. Feature #05 operates strictly in `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, and tests. It requires **zero** SQL Server schema changes (`TopologyModel.CurrentSchemaVersion` remains `2`), **zero** `ServiceBroker.Net.Service` code changes, and **zero** `ServiceBroker.Net.Testing` code changes.
- **Wire Protocol:** Zero changes to [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto).
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `<EnablePackageValidation>true</EnablePackageValidation>`).

---

## 1. Goal & Scope

Add production-grade client-side resilience and convention-based consumer configuration to `ServiceBroker.Net.Client` — **Kill Switch** (credit-flow pause/single-probe recovery leaving backlog intact in SQL Server with zero DLQ storms), **Circuit Breaker** (`Closed -> Open -> HalfOpen` fast-fail via `CircuitBreakerOpenException`), **Rate Limiter** (`FixedWindow`, `SlidingWindow`, `TokenBucket`, zero extra NuGet packages, 100% deterministic `TimeProvider` pacing), and **`ConsumerDefinition<TConsumer>`** discovery with clean precedence — completing the entire **`v2.1` Adoption Essentials** milestone.

### In Scope
- **`ServiceBroker.Net.Abstractions`:**
  - `CircuitBreakerOpenException : ServiceBrokerException` (`ServiceBroker.Net.Exceptions`).
  - Additive bounded-cardinality OTel diagnostics (`ServiceBrokerDiagnostics.Tags.ServiceBrokerResilienceState`, `ServiceBrokerDiagnostics.ResilienceStates`) and `ServiceBrokerMetrics` instruments (`servicebroker.kill_switch.transitions`, `servicebroker.circuit_breaker.transitions`, `servicebroker.circuit_breaker.rejected`, `servicebroker.rate_limit.wait.duration`).
- **`ServiceBroker.Net.Client`:**
  - `IConsumerDefinition` and `ConsumerDefinition<TConsumer>` (`ServiceBroker.Net.Client.Configuration`), `AddConsumer<TConsumer, TDefinition>()`, automatic assembly scanning in `AddConsumers(...)`, deterministic precedence (`Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint(...)`), and DI filter-registration fix for definition-added consume filters.
  - First-class fluent members directly on `IServiceBrokerClientConfigurator` (global defaults) and `IReceiveEndpointConfigurator` (per-endpoint overrides): `UseKillSwitch`, `UseCircuitBreaker`, and `UseRateLimit` (each supporting `.None()` opt-out).
  - Pure, `TimeProvider`-native resilience engines in `ServiceBroker.Net.Client.Resilience`: `KillSwitchCoordinator`, `CircuitBreakerGate`, `EndpointRateLimiter`, `EndpointResiliencePipeline`, `EndpointResilienceRegistry`, and `ClientLogEventIds` (`5001`–`5009`).
  - Shared DRY `ExceptionFilterMatcher` reused by `RetryPolicyDefinition`, `KillSwitchPolicyDefinition`, and `CircuitBreakerPolicyDefinition`.
  - Runtime & health integration: `ConsumeStreamWorker`, `DeliveryExecutionCoordinator`, `MessageDispatcher`, `ServiceBrokerClientHostedService`, `EndpointStreamState.Paused`, `EndpointStreamStateTracker`, `ServiceBrokerClientHealthCheck` (`Degraded` when paused), and `IsStreamActiveState` guard on `ActiveGrpcStreams`.
- **Documentation, Tests & Architecture Guards:**
  - Dedicated Documentation wave updating root `README.md`, `src/ServiceBroker.Net.Client/README.md`, `src/ServiceBroker.Net.Abstractions/README.md`, and `src/ServiceBroker.Net.Testing/README.md`.
  - Deterministic `TimeProvider` unit tests, `ITestHarness` integration tests, `ServiceBroker.Net.Client` layered namespace DAG guard in `ArchitectureGuardTests`, and real SQL Server Testcontainers E2E smoke test (`ResilienceKillSwitchSqlIntegrationTests`).

### Out of Scope
- Distributed / cross-pod shared rate limiters or distributed circuit breakers (policies are per-endpoint within each client process).
- Changes to `ServiceBroker.Net.Service`, `protos/servicebroker/v1/broker.proto`, SQL schema (`CurrentSchemaVersion` stays `2`), `ServiceBroker.Net.Testing`, `ServiceBroker.Net.Outbox.Abstractions`, `ServiceBroker.Net.EntityFrameworkCore`, or `ServiceBroker.Net.TestBench`.
- DI constructor injection into `ConsumerDefinition<TConsumer>` (definitions execute before `IServiceProvider` is built and require a public parameterless constructor, matching `IEndpointNameFormatter` and `IMessageTypeNameFormatter`).

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (`ConsumerDefinition<T>` Explicit & Scanned Discovery):** `AddConsumer<TConsumer, TDefinition>()` and assembly-scanning `AddConsumers(assemblies)` discover `ConsumerDefinition<TConsumer>` types and apply `EndpointName`, `ConcurrentMessageLimit`, and `ConfigureConsumer(IReceiveEndpointConfigurator)` during `ConfigureEndpoints()` (including retries, delayed redelivery, kill switch, circuit breaker, rate limit, and endpoint consume filters registered cleanly in DI).
2. **AC-2 (`ConsumerDefinition<T>` Precedence & Conflict Validation):** Precedence follows `Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint(...)` with zero duplicate filters. Explicit `AddConsumer<T, TDef>()` overrides scanned definitions for `T`. Duplicate distinct scanned definitions for the same consumer, invalid `EndpointName`, `ConcurrentMessageLimit < 1`, or missing parameterless constructors fail fast with `ServiceBrokerConfigurationException`.
3. **AC-3 (Kill Switch Trip & Zero Credit Grants):** With `UseKillSwitch(...)`, `KillSwitchCoordinator` tracks `(success, trackedFailure)` in a `TimeProvider`-based sliding window of `TrackingPeriod`. It never trips before `ActivationThreshold` completed deliveries; once `total >= ActivationThreshold && (double)failures / total >= TripThreshold`, it transitions `Closed -> Open`, clears the window, emits `Warning` `EventId 5001` + `servicebroker.kill_switch.transitions(state="open")`, and withholds all `GrantCredits` frames on `ConsumeStreamWorker`.
4. **AC-4 (Kill Switch Single-Probe Recovery & Re-Trip):** After `RestartTimeout` (via `TimeProvider.CreateTimer`), Kill Switch transitions `Open -> HalfOpen`, logs `EventId 5002` + metric `half_open`, and sends `GrantCreditsAsync(1)`. On probe `ACK`, it transitions `HalfOpen -> Closed`, logs `EventId 5003` + metric `closed`, and sends `GrantCreditsAsync(1 + heldCredits)` restoring full `ConcurrencyLimit`. On probe tracked failure, it transitions `HalfOpen -> Open`, logs `EventId 5004` + metric `open`, withholds the credit, and restarts `RestartTimeout`. Straggler deliveries settling during `HalfOpen` do not falsely resolve the probe.
5. **AC-5 (Kill Switch Exception Filtering & Neutral Outcomes):** `Handle<T>` / `Ignore<T>` (`Ignore` precedes `Handle`) control which consumer exceptions count as tracked failures. `ExpiredMessage`, `UnhandledMessage`, `MessageSerializationException`, `OutOfMemoryException`, host cancellation `OperationCanceledException`, and ignored exceptions never trip the Kill Switch; an ignored exception on a `HalfOpen` probe keeps `HalfOpen` and grants `1` credit to probe the next message.
6. **AC-6 (Kill Switch Health Check, Stream State & Reconnect Guard):** Tripping Kill Switch sets `EndpointStreamState.Paused` (`endpoint:{name} = "Paused"`, `endpoint:{name}:killSwitch = "Open"`/`"HalfOpen"`), causes `ServiceBrokerClientHealthCheck` to return **`Degraded`**, and does **not** decrement `servicebroker.grpc.streams.active`. Recovery restores `Connected` -> `Healthy`. If the gRPC stream drops while `Open`, reconnect waits out the remaining `RestartTimeout` before opening a fresh stream.
7. **AC-7 (Circuit Breaker State Machine & Fast-Fail):** With `UseCircuitBreaker(...)`, `CircuitBreakerGate` transitions `Closed -> Open` when `total >= ActiveThreshold && failures / total >= TripThreshold` within `TrackingPeriod`. While `Open` (< `ResetInterval`), deliveries immediately throw `CircuitBreakerOpenException(endpointName, remaining)` without invoking the consumer, incrementing `servicebroker.circuit_breaker.rejected`. After `ResetInterval`, it transitions `Open -> HalfOpen` allowing strictly 1 concurrent probe (concurrent deliveries fast-fail); probe success -> `Closed`, tracked failure -> `Open`, ignored exception -> stays `HalfOpen`.
8. **AC-8 (Circuit Breaker Interaction with Filters, Retries & Inbox):** `CircuitBreakerGate` runs inside `IConsumeFilter`s so `HarnessConsumeObserverFilter` records `CircuitBreakerOpenException` in `harness.Faulted` and EF Core Inbox rolls back cleanly. Tier 1 `UseImmediateRetry` skips `CircuitBreakerOpenException` by default (unless explicitly `.Handle<CircuitBreakerOpenException>()`), while Tier 2 `UseDelayedRedelivery` accepts it by default so messages defer via SQL `DialogTimer`.
9. **AC-9 (Rate Limiter Algorithms & Deterministic `TimeProvider` Pacing):** `UseRateLimit(rateLimit, interval)` (default `SlidingWindow`, 4 segments) and `UseRateLimit(cfg => cfg.FixedWindow(...) / SlidingWindow(...) / TokenBucket(...))` enforce exact throughput caps with zero extra NuGet packages, advancing deterministically under fake `TimeProvider` with zero `Thread.Sleep`, clean cancellation of queued waiters, and `servicebroker.rate_limit.wait.duration` histogram recording.
10. **AC-10 (Rate Limiter Lease Heartbeat & Credit Pacing Cooperation):** Permit acquisition occurs outside `AsyncServiceScope` (zero held app DB transactions) while `DeliveryLeaseHeartbeater` is active in `DeliveryExecutionCoordinator` (zero silent lease expiry). After settlement, `DeliveryExecutionCoordinator` awaits `WaitForCapacityAsync` before granting credits back to the broker so backlog stays queued in SQL Server when saturated. When `CircuitBreaker` is already `Open`, permit acquisition is skipped (zero wasted permits).
11. **AC-11 (Global vs Per-Endpoint Override, Isolation & `.None()` Opt-Out):** Policies configured on `IServiceBrokerClientConfigurator` apply to all endpoints with **independent per-endpoint runtime state**; per-endpoint `UseKillSwitch`/`UseCircuitBreaker`/`UseRateLimit` (or `.None()`) override global defaults cleanly.
12. **AC-12 (Strict Configuration Validation):** Invalid parameters across all three configurators (non-positive thresholds/limits/intervals, `TripThreshold` outside `(0.0, 1.0]` or `NaN`/`Infinity`, `segmentsPerWindow < 1`, null callbacks) fail fast at startup with `ServiceBrokerConfigurationException`.
13. **AC-13 (Clean Resource Disposal & Graceful Shutdown):** Disposing `ServiceBrokerClientHostedService` / `EndpointResilienceRegistry` cancels all queued rate-limiter waiters cleanly, disposes all `ITimer` instances (`KillSwitchCoordinator`, `EndpointRateLimiter`), and completes graceful shutdown within `ShutdownTimeout` even while Kill Switch is `Open` or deliveries are waiting on a rate limit.
14. **AC-14 (Architecture Guards & Zero New Dependencies):** `ArchitectureGuardTests` enforces the `ServiceBroker.Net.Client` acyclic layered namespace DAG (`Resilience` has zero `Transport`/`Runtime` imports), zero new NuGet packages in `ServiceBroker.Net.Client` or `Abstractions`, and zero SQL/ASP.NET Core Auth/Service imports.
15. **AC-15 (Real SQL Server E2E Kill Switch Smoke Test):** Against real SQL Server (Testcontainers) + `ServiceBroker.Net.Service` + `ServiceBroker.Net.Client`, enqueueing a batch while downstream fails trips Kill Switch, leaves unpulled messages safely in the SQL Service Broker queue with **zero** extra dead-letters, reports `Degraded` health, and upon downstream recovery automatically probes, closes, and drains the entire SQL backlog cleanly with zero message loss.
16. **AC-16 (Documentation, Packaging & Dual-Review Sign-Off):** Root, `Client`, `Abstractions`, and `Testing` `README.md`s document all Feature #05 capabilities accurately (pure LF, zero broken links); Release build + all 5 `.nupkg` packages pass `<EnablePackageValidation>true</EnablePackageValidation>` with zero warnings; parallel `dotnet-reviewer` and `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major).

---

## 3. Architectural Decisions & Trade-Offs

### D1. Direct Interface Members on `IServiceBrokerClientConfigurator` & `IReceiveEndpointConfigurator`
- Verified [`Directory.Build.props`](../../../Directory.Build.props) and all `.csproj` files: `<EnablePackageValidation>true</EnablePackageValidation>` has **no** `<PackageValidationBaselineVersion>`, so it validates package/TFM/ref-lib hygiene only.
- Add `AddConsumer<TConsumer, TDefinition>()`, `UseKillSwitch(...)`, `UseCircuitBreaker(...)`, and `UseRateLimit(...)` **directly** on `IServiceBrokerClientConfigurator` and `IReceiveEndpointConfigurator` (matching `UseImmediateRetry` and `UseDelayedRedelivery`), keeping the public API clean and uniform without extension-method workarounds.

### D2. Zero `ServiceBroker.Net.Service` / SQL / Proto / `Testing` Changes
- Verified line-by-line in [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs), [`EndpointReceiveWorker.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveWorker.cs), and [`CreditWindow.cs`](../../../src/ServiceBroker.Net.Service/Broker/CreditWindow.cs):
  1. When `CreditWindow` reaches `0`, `EndpointReceiveWorker.AcquireCreditsAsync` blocks cleanly in memory on `SemaphoreSlim.WaitAsync(stopAcceptingToken)` **before** calling `BeginTransactionAsync` — zero open SQL transactions, zero `WAITFOR (RECEIVE)` polling, zero lease expiries, and zero server errors.
  2. gRPC HTTP/2 stream stays healthy via `SocketsHttpHandler` (`PooledConnectionIdleTimeout = Infinite`, `KeepAlivePingDelay = 60s`, `KeepAlivePingTimeout = 30s`).
  3. **Critical Server Invariant (`CreditWindow.cs:54`):** `CreditWindow.GrantFromClient` computes `granted = Math.Min(additionalCredits, _outstanding)`, so total stream credit capacity is permanently fixed to `ConsumeStreamInit.InitialCredits`. Keep `InitialCredits = endpoint.ConcurrencyLimit` so recovery always restores full concurrency. Granting `1` probe credit still pulls strictly `1` message even when `ReceiveBatchSize > 1`. If a stream drops while Kill Switch is `Open`, `ConsumeStreamWorker.TryReconnectStreamAsync` awaits `WaitUntilReconnectAllowedAsync` before reconnecting and resets per-stream `heldCredits = 0` on detach.
- Verified in [`InMemoryEndpointQueue.cs`](../../../src/ServiceBroker.Net.Testing/Transport/InMemoryEndpointQueue.cs) and [`InMemoryConsumeStream.cs`](../../../src/ServiceBroker.Net.Testing/Transport/InMemoryConsumeStream.cs): dispatch already halts when `_credits == 0` and resumes cleanly on `GrantCreditsAsync(n)` — zero changes required in `ServiceBroker.Net.Testing`.

### D3. Pure `TimeProvider`-Native `EndpointRateLimiter` (Zero Extra NuGet Packages)
- Verified in `src/ServiceBroker.Net.Client/obj/ServiceBroker.Net.Client.csproj.nuget.dgspec.json` (`packagesToPrune`):
  1. **`System.Threading.RateLimiting` is NOT part of `Microsoft.NETCore.App` in `.NET 10`** (it ships only in `Microsoft.AspNetCore.App` or as an out-of-band NuGet package for `Microsoft.NET.Sdk` libraries like `ServiceBroker.Net.Client`).
  2. `.NET 10`'s `FixedWindowRateLimiter`, `SlidingWindowRateLimiter`, and `TokenBucketRateLimiter` **still do not accept `TimeProvider`**, preventing deterministic `FakeTimeProvider` unit testing.
- **Decision:** Implement a small, clean, zero-dependency **`EndpointRateLimiter`** in `ServiceBroker.Net.Client.Resilience` backed solely by BCL `Lock`, FIFO `Queue<Waiter>`, and **`TimeProvider`** (`GetTimestamp()`, `GetElapsedTime()`, `CreateTimer()`), supporting `FixedWindow`, `SlidingWindow`, and `TokenBucket` plus `WaitForCapacityAsync`.
- **Trade-Off:** Strictly zero new NuGet packages and 100% deterministic virtual-time testing (if the user explicitly prefers referencing the `System.Threading.RateLimiting` NuGet package instead, that would require adding a dependency and accepting wall-clock timing in rate-limiter unit tests).

### D4. Optimal 10-Layer Resilience Pipeline Order
```text
SQL Server Queue (ServiceBroker.Net.Service CreditWindow)
 │
 ▼ [Layer 0 — Credit Flow: ConsumeStreamWorker + DeliveryExecutionCoordinator]
   ├─ Kill Switch (Outermost):
   │    • Observes final per-delivery outcome (after Tier 1 retries & filters)
   │    • Open: withholds GrantCredits (heldCredits++); 0 SQL pulls, 0 DLQ churn
   │    • HalfOpen (after RestartTimeout via TimeProvider.CreateTimer): grants 1 probe credit
   │    • Probe ACK -> Closed (grants 1 + remaining heldCredits); Probe tracked failure -> Open
   └─ Rate Limit Credit Pacing:
        • After settlement (when creditsToGrant > 0), awaits rateLimiter.WaitForCapacityAsync(...)
          before sending GrantCreditsAsync so excess backlog stays in SQL Server (0 idle SQL txs)
 │
 ▼ [Layer 1 — DeliveryExecutionCoordinator]
   └─ DeliveryLeaseHeartbeater active around full MessageDispatcher.DispatchAsync(...)
      (prevents silent broker lease expiry during rate-limit waits or immediate retry delays)
 │
 ▼ [Layer 2 — MessageDispatcher Pre-Flight (zero resilience budget wasted)]
   ├─ Envelope deserialization + MessageUpcasterPipeline
   ├─ TTL Expiration check (FR-044)
   └─ Consumer Binding match check (UnhandledMessagePolicy)
 │
 ▼ [Layer 3 — Tier 1 Immediate Retry Loop (FR-036)]
   │  (By default skips CircuitBreakerOpenException unless explicitly .Handle<CircuitBreakerOpenException>())
   ▼ [Layer 4 — Per-Attempt Rate Limit Permit Acquisition]
     • Runs BEFORE creating AsyncServiceScope (so EF Core Inbox never holds an app DB tx while waiting)
     • Runs INSIDE ImmediateRetry so retry storms cannot burst past downstream rate limits
     • Fast-path skip: if CircuitBreaker is already Open (non-consuming peek), skip permit acquisition so
       fast-failed messages waste 0 rate-limit permits and flow straight to CircuitBreakerOpenException
     │
     ▼ [Layer 5 — AsyncServiceScope + AtomicOutgoingBuffer]
       ▼ [Layer 6 — Global ConsumeFilters (FIFO) -> Endpoint ConsumeFilters (FIFO)]
         • HarnessConsumeObserverFilter observes CircuitBreakerOpenException in harness.Faulted
         • EF Core Inbox filter rolls back cleanly on CircuitBreakerOpenException
         • User logging/telemetry filters observe full failure lifecycle
         │
         ▼ [Layer 7 — CircuitBreakerGate]
           • Closed: invokes consumer; updates sliding window (TimeProvider)
           • Open: throws CircuitBreakerOpenException immediately (0 consumer calls)
           • HalfOpen: allows strictly 1 concurrent probe; concurrent calls fast-fail
           │
           ▼ [Layer 8 — IConsumer<TMessage>.ConsumeAsync(...)]
 │
 ▼ [Layer 9 — Terminal Settlement & Kill Switch Feedback]
   • ACK -> KillSwitch records Success
   • Tier 2 DelayedRedelivery (accepts CircuitBreakerOpenException by default so SQL DialogTimer retries
     after ResetInterval) / Tier 4 DeadLetter / RequestFault -> KillSwitch evaluates Handle/Ignore rules
   • Expired / Unhandled / MessageSerializationException / host-cancellation OCE -> Neutral (never trips Kill Switch)
```

### D5. Kill Switch Concurrency, Straggler Isolation & `ActiveGrpcStreams` Metric Safety
- `KillSwitchCoordinator` guards state, sliding window, `_heldCredits`, `_probePendingDispatch`, and `_activeProbeDeliveryId` under a single `Lock` (never held across `await`).
- When `RestartTimeout` fires, `Open -> HalfOpen` decrements `_heldCredits--` (if `> 0`), sets `_probePendingDispatch = true`, and invokes a guarded fire-and-observe callback `GrantCreditsAsync(1)`.
- The next delivery claims `_activeProbeDeliveryId = delivery.DeliveryId`; late stragglers settling during `HalfOpen` (`deliveryId != _activeProbeDeliveryId`) increment `_heldCredits++` and return `0` credits without prematurely resolving the probe.
- Probe outcomes: `Success (ACK)` -> `Closed` (returns `1 + _heldCredits`), `TrackedFailure` -> `Open` (re-arms timer, returns `0`), `Ignored` -> stays `HalfOpen` (sets `_probePendingDispatch = true`, returns `1`).
- Add `IsStreamActiveState(s) => s is EndpointStreamState.Connected or EndpointStreamState.Paused` in `ConsumeStreamWorker.TransitionState` so `Connected <-> Paused` transitions never corrupt `servicebroker.grpc.streams.active`.

### D6. `EndpointStreamStateTracker` & `ServiceBrokerClientHealthCheck`
- Add `EndpointStreamState.Paused = 3` and optional per-endpoint Kill Switch detail (`SetKillSwitchState` / `TryGetKillSwitchState`).
- `ServiceBrokerClientHealthCheck` adds `endpoint:{name}` (`"Connected"`, `"Paused"`, `"Reconnecting"`, `"Stopped"`) and `endpoint:{name}:killSwitch` (`"Open"` or `"HalfOpen"` when paused/probing), reporting `Healthy` (all connected), `Unhealthy` (zero connected and zero paused), or `Degraded` (any paused or partial connected).

### D7. `ConsumerDefinition<TConsumer>` Precedence & DI Filter Registration Fix
- Precedence: `Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint(...)`.
- Store explicit `ReceiveEndpoint` callbacks so matching endpoints run `definition.Configure(ep)` first and the explicit callback once after (zero duplicate filters). Explicit `ep.ConfigureConsumer<TConsumer>()` skips auto-binding in `ConfigureEndpoints()`.
- `AddConsumer<TConsumer, TDefinition>()` overrides any scanned definition for `TConsumer`. Duplicate distinct scanned definitions throw `ServiceBrokerConfigurationException`. Definitions require a public parameterless constructor.
- **DI Fix in [`ServiceBrokerClientServiceCollectionExtensions.cs`](../../../src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs):** register scoped filter types from `snapshot.GlobalConsumeFilterTypes`, `snapshot.GlobalSendFilterTypes`, `snapshot.GlobalPublishFilterTypes`, and `snapshot.Endpoints.SelectMany(static e => e.EndpointConsumeFilterTypes)` (previously missed filters added inside `ConfigureEndpoints()` / `ConsumerDefinition<T>`).

### D8. Startup Guardrail, `TimeProvider` Resolution & Per-Endpoint Isolation
- `EndpointResilienceRegistry` resolves `sp.GetService<TimeProvider>() ?? TimeProvider.System` so `ServiceBroker.Net.Testing` (`TestHarnessOptions.TimeProvider`) controls all timers natively.
- Emit `Warning` `EventId 5009` in `ServiceBrokerClientHostedService.StartAsync` when `RateLimitPolicy.IsEnabled` and `ConcurrencyLimit > 1` yield estimated worst-case initial burst wait `((ConcurrencyLimit - 1) / permitsPerSecond) > 30s`.
- Global policies still instantiate **independent** runtime state per endpoint so one failing endpoint never pauses, breaks, or throttles others.

---

## 4. Public API Summary, DI Lifetimes, Event IDs & Namespace DAG

### Key Public Types & Defaults
- **`ServiceBroker.Net.Exceptions.CircuitBreakerOpenException`** (`EndpointName`, `RetryAfter`)
- **`ServiceBroker.Net.Diagnostics.ServiceBrokerDiagnostics`**: `Tags.ServiceBrokerResilienceState = "servicebroker.resilience.state"`, `ResilienceStates.{Closed, Open, HalfOpen}`
- **`ServiceBroker.Net.Diagnostics.ServiceBrokerMetrics`**: `RecordKillSwitchStateTransition`, `RecordCircuitBreakerStateTransition`, `RecordCircuitBreakerRejected`, `RecordRateLimitWait`
- **`ServiceBroker.Net.Client.Configuration`**: `IConsumerDefinition`, `ConsumerDefinition<TConsumer>`, `IKillSwitchConfigurator`, `ICircuitBreakerConfigurator`, `RateLimitAlgorithm`, `IRateLimitConfigurator`, plus fluent methods on `IServiceBrokerClientConfigurator` and `IReceiveEndpointConfigurator`
- **`ServiceBrokerClientDefaults`**: Kill Switch (`10` activation, `0.15` trip, `1m` restart, `1m` tracking), Circuit Breaker (`5` active, `0.15` trip, `1m` reset, `1m` tracking), Rate Limit (`4` sliding window segments)

### `ServiceBroker.Net.Client` DI Lifetimes
| Service | Lifetime | Notes |
| :--- | :--- | :--- |
| `EndpointResilienceRegistry` | `Singleton` (`IDisposable`) | Per-endpoint `EndpointResiliencePipeline`; receives `TimeProvider` |
| Compiled resilience policies | Immutable in `ClientConfigurationSnapshot` (`Singleton`) | Compiled once at startup |
| Endpoint filters from `ConsumerDefinition<T>` | `Scoped` (`TryAddScoped`) | Collected from `snapshot.Endpoints` |

### Structured Log Event IDs (`ClientLogEventIds`)
| EventId | Constant | Level | Purpose |
| :---: | :--- | :--- | :--- |
| `5001` | `KillSwitchTripped` | `Warning` | Kill Switch transitioned `Closed -> Open` |
| `5002` | `KillSwitchProbing` | `Information` | Kill Switch transitioned `Open -> HalfOpen` (1 probe credit) |
| `5003` | `KillSwitchClosed` | `Information` | Probe succeeded; Kill Switch restored `Closed` |
| `5004` | `KillSwitchProbeFailed` | `Warning` | Probe failed; Kill Switch re-opened |
| `5005` | `CircuitBreakerOpened` | `Warning` | Circuit Breaker transitioned `Closed`/`HalfOpen -> Open` |
| `5006` | `CircuitBreakerHalfOpen` | `Information` | Circuit Breaker transitioned `Open -> HalfOpen` |
| `5007` | `CircuitBreakerClosed` | `Information` | Circuit Breaker probe succeeded; restored `Closed` |
| `5008` | `RateLimitWaitThrottled` | `Debug` | Delivery waited for rate-limit permit |
| `5009` | `RateLimitConcurrencyWarning` | `Warning` | High `ConcurrencyLimit` + strict rate limit (> 30s burst wait) |

### `ServiceBroker.Net.Client` Layered Namespace DAG
```text
Security      -> []
Configuration -> [Security, ServiceBroker.Net.Client]
Resilience    -> [Configuration, ServiceBroker.Net.Client]
Extensibility -> []
Transport     -> [Configuration, ServiceBroker.Net.Client]
Runtime       -> [Configuration, Extensibility, Resilience, Transport, ServiceBroker.Net.Client]
Health        -> [Configuration, Runtime, ServiceBroker.Net.Client]
Root          -> [Configuration, Extensibility, Health, Resilience, Runtime, Security, Transport]
```

---

## 5. Execution Rules & 6-Wave Breakdown

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–5 MUST run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (plus pack checks in Waves 1 & 3, markdown hygiene in Wave 4, SQL integration test in Wave 5).
3. **Final Gate & Parallel Dual Review (Wave 6):** Release build + all-5 `.nupkg` audit, Release unit + SQL integration tests, parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and roadmap status closure.
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-abstractions-consumer-definitions-and-resilience-config.md`](./wave-1-abstractions-consumer-definitions-and-resilience-config.md) | `dotnet-implementer` (sequential) | `CircuitBreakerOpenException`, OTel metrics/tags, defaults, shared `ExceptionFilterMatcher`, `ConsumerDefinition<T>` discovery & precedence, resilience configurators/policies, DI filter registration fix, Wave 1 unit tests. | Format + Build + Pack (`Abstractions`) + Unit |
| **Wave 2** | [`wave-2-timeprovider-resilience-engines.md`](./wave-2-timeprovider-resilience-engines.md) | `dotnet-implementer` (sequential) | `ClientLogEventIds` (`5001`–`5009`), `EndpointRateLimiter`, `CircuitBreakerGate`, `KillSwitchCoordinator`, `EndpointResiliencePipeline`, `EndpointResilienceRegistry`, Wave 2 unit tests. | Format + Build + Unit |
| **Wave 3** | [`wave-3-runtime-credit-flow-health-and-di.md`](./wave-3-runtime-credit-flow-health-and-di.md) | `dotnet-implementer` (sequential) | `EndpointStreamState.Paused`, `EndpointStreamStateTracker`, `MessageDispatcher`, `DeliveryExecutionCoordinator`, `ConsumeStreamWorker`, `ServiceBrokerClientHostedService` (`5009`), `ServiceBrokerClientHealthCheck`, DI wiring, `ResilienceRuntimeIntegrationTests`. | Format + Build + Pack (`Client`) + Unit |
| **Wave 4** | [`wave-4-documentation-and-readme-updates.md`](./wave-4-documentation-and-readme-updates.md) | `dotnet-implementer` (sequential) | Update root `README.md`, `Client/README.md`, `Abstractions/README.md`, and `Testing/README.md`. | LF/Link check + Format + Build |
| **Wave 5** | [`wave-5-architecture-guards-and-sql-e2e-smoke.md`](./wave-5-architecture-guards-and-sql-e2e-smoke.md) | `dotnet-implementer` (sequential) | `Client` DAG guard in `ArchitectureGuardTests` and real SQL Server Testcontainers smoke test `ResilienceKillSwitchSqlIntegrationTests`. | Format + Build + Unit + SQL Integration |
| **Wave 6** | [`wave-6-packaging-release-gate-and-dual-review.md`](./wave-6-packaging-release-gate-and-dual-review.md) | Gate + Dual Reviewers (read-only) | Release build + all-5 `.nupkg` audit, Release unit + SQL integration tests, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (max 3 fix rounds), status closure. | Full Release Gate + Dual `PASS` |
