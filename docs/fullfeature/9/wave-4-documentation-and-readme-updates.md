# Wave 4 — Documentation & `README.md` Updates

## Goal

Update all affected package `README.md` files, the root `README.md`, reliability architecture docs, and the operations runbook to document automatic `Fault<T>` event publishing, `urn:fault:{innerUrn}`, 5-layer fault-loop suppression, `ImplicitFaultPublishForConsumers`, all 5 lifecycle observers, new log event IDs, and new OTel metrics — maintaining pure UTF-8 (no BOM), pure LF (`\n`), trailing LF, and zero broken relative links.

---

## Files to Modify (6)

1. [`README.md`](../../../README.md)
   - Add `Fault<T>` event publishing and the 5 lifecycle observers (`IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, `IPublishObserver`) to the feature summary.
   - Add a concise quick-start snippet (`PublishFaults`, `IConsumer<Fault<SubmitOrder>>`, `Add*Observer<T>()`, `IBus.Connect*Observer(...)`).
   - Mention `servicebroker.faults.published` and `servicebroker.observers.errors` metrics.

2. [`src/ServiceBroker.Net.Abstractions/README.md`](../../../src/ServiceBroker.Net.Abstractions/README.md)
   - Document `Fault`, `Fault<TMessage>`, `FaultExceptionInfo`, `FaultHostInfo`, `ReceiveContext`, `DefaultMessageTypeNameFormatter.FaultUrnPrefix` (`urn:fault:{innerUrn}` with SHA-256 truncation), and the 5 observer interfaces with default no-op implementations.

3. [`src/ServiceBroker.Net.Client/README.md`](../../../src/ServiceBroker.Net.Client/README.md)
   - Document `PublishFaults` configuration and precedence (`Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`), `IConsumer<Fault<T>>`, catch-all `IConsumer<Fault>`, polymorphic `IConsumer<Fault<TBase>>`, stack-trace redaction (`IncludeStackTraceInDeadLetters`), `Add*Observer<TObserver>()`, and `IBus.Connect*Observer(...)` (Singleton lifetime, zero circular DI, exception isolation).

4. [`src/ServiceBroker.Net.Testing/README.md`](../../../src/ServiceBroker.Net.Testing/README.md)
   - Document in-memory testing of `IConsumer<Fault<T>>`, `IConsumer<Fault>`, `harness.Published.AnyAsync<Fault<T>>()`, `harness.Published.AnyAsync<Fault>()`, and lifecycle observers (`harness.Bus.Connect*Observer(...)`).

5. [`docs/spec/08-reliability.md`](../../spec/08-reliability.md)
   - Document atomic DLQ + `Fault<T>` transaction flow via `DeliveryNack.fault_publishes = 11`, Layer 1 exact derived fault-URN validation, Layer 2 `GrpcSecurityOptions.ImplicitFaultPublishForConsumers`, 5-layer `Fault<Fault<T>>` loop suppression, non-emission boundaries (RPC `RequestFault`, deserialization, expired, unhandled, Tier 3 `PoisonMessageGuard`, host shutdown), and `MessageTooLargeException` DLQ-only fallback.

6. [`docs/operations-runbook.md`](../../operations-runbook.md)
   - Add Feature #04 ACL recipes for `ImplicitFaultPublishForConsumers = true` vs `false` (granting `AllowPublish` on `urn:fault:*` + `urn:message:servicebroker.net:fault:v1`).
   - Document structured log event IDs: Service `3004` (`FaultEventPublished`), `3005` (`FaultPublishValidationRejected`); Client `6001` (`FaultEventPublished`), `6002` (`FaultEventBuildFailed`), `6003` (`FaultOfFaultSuppressed`), `6004` (`ObserverCallbackFaulted`).
   - Document OTel counters `servicebroker.faults.published` and `servicebroker.observers.errors` (`servicebroker.observer.kind`).

---

## Deterministic Gate (Wave 4)

1. Confirm all 6 modified Markdown files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), end with a single LF, and have zero broken relative links.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
