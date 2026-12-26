# Wave 5 — Documentation & Package `README.md` Updates

## Goal

Author the complete NuGet package documentation for `ServiceBroker.Net.Sagas` and update all affected package and root `README.md` files with pure LF line endings, valid relative links, and zero third-party trademarks.

---

## 1. New File (1)

1. **`src/ServiceBroker.Net.Sagas/README.md`**
   - Package overview & installation (`ServiceBroker.Net.Sagas` + optional `ServiceBroker.Net.EntityFrameworkCore` & `ServiceBroker.Net.Testing`).
   - Quickstart (`OrderState` + `OrderStateMachine` + `AddSagaStateMachine` + `ConfigureEndpoints`).
   - DSL reference: `Initially`, `During`, `DuringAny`, `WhenEnter`/`WhenLeave`/`WhenEnterAny`/`WhenLeaveAny`, `Finally`, `CompositeEvent`, `If`/`IfElse`/`Switch`, `Catch<TException>`, DI `Activity<TActivity>()`, `Respond`/`RespondAsync`, `SetCompletedWhenFinalized`.
   - Correlation guide: `CorrelateById`, `CorrelateBy` (parameterized SQL translation via `ParameterBox<T>`), `CorrelateByContextId`, `SelectId`, `SetSagaFactory`, `InsertOnInitial`.
   - Missing-instance (`Fault`, `Discard`, `Execute`, `ExecuteAsync`) & unhandled-event (`Throw`, `Ignore`) policies.
   - Scheduling & stale-token guard (`Schedule`, `Unschedule`, reschedule auto-cancel, `"x-sb-saga-schedule-token"`, default point-to-point routing vs `UsePublish = true`).
   - Concurrency modes (`Optimistic` vs `Pessimistic`), EF Core Outbox/Inbox single-transaction atomicity, `SqlServerRetryingExecutionStrategy` compatibility, and **`PartitionKey = CorrelationId`** recommendation for strict per-saga FIFO via SQL Server Service Broker conversation groups.
   - Observability: OpenTelemetry spans, bounded `servicebroker.sagas.*` metrics, and `SagaLogEventIds` `9001`–`9010`.
   - Testing with `ITestHarness.GetSagaStateMachineHarness<TMachine, TState>()`.

---

## 2. Updated Files (5)

1. **`README.md`** (root) — add `ServiceBroker.Net.Sagas` to the packages table, feature highlights, and quick example link.
2. **`src/ServiceBroker.Net.EntityFrameworkCore/README.md`** — add `EntityFrameworkRepository<TState, TDbContext>`, `SagaClassMap<TState>`, `AddServiceBrokerSagaState<TState>`, `Optimistic` vs `Pessimistic` locking strategies, and single-transaction Saga + Outbox + Inbox atomicity.
3. **`src/ServiceBroker.Net.Testing/README.md`** — add `GetSagaStateMachineHarness<TStateMachine, TState>()`, `ISagaProbeList<TState>`, virtual-time scheduling tests, and SQLite EF Core repository example.
4. **`src/ServiceBroker.Net.Client/README.md`** — mention additive `AddConsumer(Type, IConsumerDefinition?)`, `ConfigureConsumer(Type)`, and `IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()` extensibility seams briefly.
5. **`src/ServiceBroker.Net.Abstractions/README.md`** — mention optional `SendContext.ScheduleTokenId`.

---

## 3. Verification Gate

1. Confirm all 6 markdown files are UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, and zero trailing whitespace.
2. Run zero-trademark check across all modified/new files (confirm zero third-party broker or framework trademarks).
3. Verify all relative markdown links resolve to existing files.
4. `dotnet format --verify-no-changes --no-restore`
5. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
