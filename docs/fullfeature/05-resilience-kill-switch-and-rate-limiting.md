# 05 — Circuit Breaker, Kill Switch, Rate Limiting & `ConsumerDefinition<T>` [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented across `Abstractions` and `Client` (zero `Service`/`protos`/`Testing` changes and zero new NuGet packages) with `TimeProvider`-native `KillSwitchCoordinator`, `CircuitBreakerGate`, `EndpointRateLimiter`, `ConsumerDefinition<TConsumer>` discovery/precedence, `Paused`/`Degraded` health reporting, and real SQL Server E2E verification (see execution plan [`docs/fullfeature/5/`](./5/README.md)). |
| **Priority** | **#5** (`v2.1` Adoption Essentials) |
| **Estimated Adoption Multiplier** | **8.5 / 10** — High everyday reliability and DX win: prevents cascading outages when downstream APIs/DBs go down (without flooding DLQs) and eliminates repetitive per-endpoint boilerplate via `ConsumerDefinition<T>`. |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Client` (zero changes required in `ServiceBroker.Net.Service` or `protos`). |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (additive fluent APIs on `IReceiveEndpointConfigurator` and `IServiceBrokerClientConfigurator`). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

When a downstream payment gateway or database experiences an outage, ServiceBroker.NET consumers currently retry (Tier 1 & Tier 2) and then dead-letter **every** message in the queue. MassTransit solves this cleanly with:
- **Kill Switch:** Stops pulling/consuming new messages on an endpoint after a failure threshold, waits a restart timeout, then probes recovery.
- **Circuit Breaker:** Trips open when failure rate exceeds threshold, preventing futile downstream calls.
- **Rate Limiter:** Caps throughput (e.g., `100` messages / `1 second`) to protect fragile downstream APIs.
- **`ConsumerDefinition<T>`:** Co-locates endpoint name, concurrency, retries, kill switch, and rate limit settings alongside the consumer class for clean `AddConsumers()` + `ConfigureEndpoints()` discovery.

---

## 2. Architecture & Design (Client-Side Credit-Flow Integration)

Because `ServiceBroker.Net.Client` uses **credit-based bidirectional gRPC streaming** (`ConsumeStreamWorker` + `CreditWindow`), pause/resume maps natively without polling or losing messages:

1. **Kill Switch (`KillSwitchCoordinator`):**
   - Tracks sliding window outcomes (`ActivationThreshold`, `TripThreshold` %, `RestartTimeout`, `TrackingPeriod`).
   - When tripped:
     - Stops issuing `GrantCredits` frames on `ConsumeStreamWorker` (leaving messages safely inside SQL Server's native queue with **zero** DLQ churn or rollback spikes).
     - Reports `Degraded` / paused state on `EndpointStreamStateTracker` (surfaced in `ServiceBrokerClientHealthCheck` and structured logs).
     - After `RestartTimeout`, grants `1` probe credit. Success closes the switch and restores full `ConcurrencyLimit` credits; failure resets the timer.
2. **Circuit Breaker (`CircuitBreakerConsumeFilter`):**
   - Per-endpoint or global `IConsumeFilter` supporting `Closed` → `Open` → `HalfOpen` states using `TimeProvider` (unit-testable with `FakeTimeProvider`).
   - Optional `ActiveThreshold` and exception filtering (`Handle<T>` / `Ignore<T>`).
3. **Rate Limiter (`RateLimitConsumeFilter`):**
   - Uses .NET's built-in `System.Threading.RateLimiting` (`SlidingWindowRateLimiter` / `TokenBucketRateLimiter` / `FixedWindowRateLimiter`) — zero extra NuGet dependencies.
   - Respects `DeliveryLeaseHeartbeater` while awaiting a permit (or pauses credit replenishment if wait exceeds lease budget).
4. **`ConsumerDefinition<TConsumer>`:**
   - Base class with `EndpointName`, `ConcurrentMessageLimit`, and virtual `ConfigureConsumer(IReceiveEndpointConfigurator endpoint, ...)`.
   - `AddConsumer<TConsumer, TDefinition>()` and automatic assembly scanning in `AddConsumers(...)` so `ConfigureEndpoints()` applies definitions automatically.

---

## 3. Public API Design

Namespace: `ServiceBroker.Net.Client.Configuration`

- On `IReceiveEndpointConfigurator` (and global `IServiceBrokerClientConfigurator`):
  - `UseKillSwitch(Action<IKillSwitchConfigurator> configure)` (`SetActivationThreshold`, `SetTripThreshold`, `SetRestartTimeout`, `SetTrackingPeriod`, `Handle<T>`, `Ignore<T>`)
  - `UseCircuitBreaker(Action<ICircuitBreakerConfigurator> configure)` (`ActiveThreshold`, `TripThreshold`, `ResetInterval`, `TrackingPeriod`)
  - `UseRateLimit(int rateLimit, TimeSpan interval)` / `UseRateLimit(RateLimiterOptions...)`
- `public abstract class ConsumerDefinition<TConsumer> : IConsumerDefinition where TConsumer : class`
- `AddConsumer<TConsumer, TDefinition>()` on `IServiceBrokerClientConfigurator`

---

## 4. Ordered Implementation Waves

1. **Wave 1 — `ConsumerDefinition<T>` Discovery & Endpoint Application:**
   - Add `IConsumerDefinition`, `ConsumerDefinition<TConsumer>`, and wire discovery into `ServiceBrokerClientConfigurator` + `ConfigureEndpoints()`.
2. **Wave 2 — Rate Limiter & Circuit Breaker Filters:**
   - Implement `RateLimitConsumeFilter` (built on `System.Threading.RateLimiting`) and `CircuitBreakerConsumeFilter` (using `TimeProvider`).
   - Emit structured `[LoggerMessage]` events and `Meter("ServiceBroker.Net")` counters for state transitions.
3. **Wave 3 — Kill Switch Integrated with `ConsumeStreamWorker`:**
   - Add `KillSwitchCoordinator` wired into `ConsumeStreamWorker`'s credit replenishment path so tripped endpoints hold back credits instead of dead-lettering messages.
   - Surface paused state in `EndpointStreamStateTracker` / `ServiceBrokerClientHealthCheck`.
4. **Wave 4 — Tests & Review:**
   - Unit tests with `FakeTimeProvider` covering every state transition (`Closed` → `Open` → `HalfOpen` → `Closed`), credit suspension/single-probe recovery, rate-limiter pacing, and `ConsumerDefinition<T>` overrides.
   - E2E smoke test proving SQL queue stays intact during tripped Kill Switch.

---

## 5. Risks & Guardrails

- **In-Flight Lease Starvation:** When `RateLimitConsumeFilter` waits for a token, it MUST cooperate with `DeliveryLeaseHeartbeater` so waiting messages don't silently expire their broker delivery lease. Prefer gating credit issuance on `ConsumeStreamWorker` when rate limits are strict.
- **No Duplicate `CircuitBreaker` + `KillSwitch` Thrashing:** Document recommended ordering (`KillSwitch` outermost via credits, then `Retry`, then `CircuitBreaker` or `RateLimit`).
- **Package Validation:** Keep all new methods additive on `IReceiveEndpointConfigurator` (or provide extension methods if binary compatibility check flags interface additions under `<EnablePackageValidation>true</EnablePackageValidation>`!).

> **Binary Compatibility Note:** Because `ServiceBroker.Net.Client` enables `<EnablePackageValidation>true</EnablePackageValidation>`, prefer **extension methods** on `IReceiveEndpointConfigurator` / `IServiceBrokerClientConfigurator` instead of adding abstract members directly to existing public interfaces (avoiding breaking custom implementers in `v2.x`).

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Kill Switch trips at exact ratio, stops credit grants, emits single probe after `RestartTimeout`, recovers on probe success; Circuit Breaker ignores excluded exceptions; Rate Limiter caps throughput; `ConsumerDefinition<T>` sets endpoint name, concurrency, and retry policy during `ConfigureEndpoints()`. |
| **Integration / E2E** | Tripped Kill Switch stops pulling from SQL Server queue with zero dead-letters; clearing downstream fault resumes consumption automatically and drains backlog cleanly. |
