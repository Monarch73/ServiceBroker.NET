# Wave 4 — Documentation & `README.md` Updates

## Goal

Document Feature #05 (`Kill Switch`, `Circuit Breaker`, `Rate Limiting`, `ConsumerDefinition<T>`, `CircuitBreakerOpenException`, new OTel diagnostics/metrics, health-check `Paused`/`Degraded` reporting, and deterministic virtual-time testing via `TestHarnessOptions.TimeProvider`) accurately across the 4 affected markdown files.

---

## Files to Modify

1. **`README.md` (repository root):**
   - Add Feature #05 resilience summary (`Kill Switch`, `Circuit Breaker`, `Rate Limiting`, `ConsumerDefinition<T>`) to Core Technical Capabilities and the Client resilience overview.
2. **`src/ServiceBroker.Net.Client/README.md`:**
   - Add dedicated **Resilience (Kill Switch, Circuit Breaker & Rate Limiting)** and **`ConsumerDefinition<T>`** sections with copy-pasteable C# 14 examples, recommended pipeline ordering (`KillSwitch` outermost via credits -> `ImmediateRetry` -> `RateLimit` -> `ConsumeFilters` -> `CircuitBreaker` -> `Consumer`), option defaults, health-check `Degraded`/`Paused` behavior, and `ServiceBroker.Net.Client.Configuration` namespace table updates.
3. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Document `CircuitBreakerOpenException` (`ServiceBroker.Net.Exceptions`), `ServiceBrokerDiagnostics.Tags.ServiceBrokerResilienceState` / `ResilienceStates`, and the 4 new `ServiceBrokerMetrics` instruments.
4. **`src/ServiceBroker.Net.Testing/README.md`:**
   - Add a concise example/note showing deterministic virtual-time testing of `UseKillSwitch`, `UseCircuitBreaker`, `UseRateLimit`, and `ConsumerDefinition<T>` via `TestHarnessOptions.TimeProvider`.

Leave unchanged:
- `src/ServiceBroker.Net.Outbox.Abstractions/README.md`
- `src/ServiceBroker.Net.EntityFrameworkCore/README.md`
- `src/ServiceBroker.Net.TestBench/README.md`

---

## Wave 4 Gate

1. Verify all 4 modified markdown files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), end with a trailing LF, have zero trailing whitespace, and have zero broken relative markdown links.
2. Run sequentially:
   - `dotnet --version` (confirm `10.x`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
