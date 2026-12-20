# Wave 3 — Virtual Time, Poison Guard, Package README & Unit Tests

## Goal

Finalize edge-case fidelity (virtual `TimeProvider` timers, `InjectRawEnvelopeAsync`, `SimulatePoisonGuard` / `SimulateDeliveryAbandonAsync`), write the NuGet package `README.md`, harden `ArchitectureGuardTests`, and add a comprehensive unit test suite.

---

## Deliverables

1. **Audit & Finalize Edge Cases in `ServiceBroker.Net.Testing`:**
   - Verify `InMemoryDelayedRedeliveryScheduler` fires delayed redeliveries instantaneously when `ManualTimeProvider.Advance(...)` moves past `delaySeconds`.
   - Verify `RequestAsync` timeout uses harness `TimeProvider` and throws `RequestTimeoutException` when `ManualTimeProvider.Advance(...)` crosses `timeout`.
   - Verify `SendHeartbeatAsync` extends delivery lease on harness `TimeProvider` and yields `ConsumeServerEventKind.LeaseExtended`.
   - Verify `InjectRawEnvelopeAsync` delivers raw/corrupt bytes and produces `DeadLetterReason.DeserializationFailed` with `RawBodyBase64` populated on the recorded `DeadLetterEnvelope`.
   - Verify `SimulateDeliveryAbandonAsync` increments `AbandonCount`, rolls back / re-queues below threshold, and quarantines to `DeadLettered` with `DeadLetterReason.PoisonMessageQuarantined` once reaching `endpoint.PoisonRollbackThreshold` (or `TestHarnessOptions.DefaultPoisonRollbackThreshold`) when `SimulatePoisonGuard` is `true`.
   - Verify `InMemoryBrokerState` enforces strict FIFO per `PartitionKey` (message #2 with same `PartitionKey` waits until message #1 settles, while message #3 with a different `PartitionKey` dispatches immediately if credits allow).
2. **`src/ServiceBroker.Net.Testing/README.md`:**
   - NuGet package README matching the tone/structure of `src/ServiceBroker.Net.Abstractions/README.md` and `src/ServiceBroker.Net.Client/README.md` (Installation, Quickstart snippet using `AddServiceBrokerTestHarness`, `ITestHarness` probe lists, `TimeProvider` virtual time tip, documented intentional differences from real SQL Server Service Broker, License/Repository links).
3. **`src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs` (edit):**
   - Add `TestingAssemblyHasZeroSqlClientZeroServiceAndZeroTestBenchDependencies()`.
4. **`src/ServiceBroker.Net.Tests/Unit/ManualTimeProvider.cs` (new):**
   - Compact, thread-safe manual `TimeProvider` helper (avoiding any new external NuGet package like `Microsoft.Extensions.TimeProvider.Testing`) supporting `UtcNow`, `Advance(TimeSpan)`, and deterministic `CreateTimer`.
5. **`src/ServiceBroker.Net.Tests/Unit/InMemoryTestHarnessUnitTests.cs` (new):**
   - Cover all 13 scenarios:
     1. Send & SendBatch + `PartitionKey` strict FIFO ordering,
     2. Publish & PublishBatch + polymorphic interface/base URN fan-out & exact subscriber counts,
     3. Request/Response (single reply, discriminated dual `Response<T1, T2>`, `RequestFaultException`, `RequestTimeoutException` via `ManualTimeProvider`),
     4. Atomic consume-and-forward (`FR-047`) commit on `ACK` and discard on consumer exception/retry,
     5. Tier 1 immediate retry (fault recorded on failed attempt, consumed recorded on retry success) + `Handle<T>`/`Ignore<T>`,
     6. Tier 2 delayed redelivery driven instantaneously via `ManualTimeProvider.Advance(...)` (including `sb-redelivery-count` increment & exhaustion to DLQ),
     7. Tier 3 poison quarantine (`DeadLetterReason.PoisonMessageQuarantined`) when `SimulatePoisonGuard` is enabled,
     8. Corrupt raw envelope (`InjectRawEnvelopeAsync`) -> `DeadLetterReason.DeserializationFailed` + `RawBodyBase64`,
     9. Expired TTL (`ExpiredMessagePolicy.Discard` & `MoveToDeadLetter`) and Unhandled (`Discard` & `MoveToDeadLetter`),
     10. Custom `IConsumeFilter`/`ISendFilter`/`IPublishFilter` + `IMessageUpcaster` execution,
     11. `GetConsumerHarness<TConsumer>()` scoping when multiple consumers exist,
     12. Max message size enforcement (`MessageTooLargeException`),
     13. Graceful `StopAsync`/`DisposeAsync` draining, idempotent `StartAsync`/`StopAsync`, and overriding a pre-existing `AddServiceBrokerClient(...)` registration.

---

## Wave 3 Gate

Run sequentially:
1. `dotnet format --verify-no-changes --no-restore`
2. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
3. `dotnet test --no-build --filter TestCategory=Unit`
