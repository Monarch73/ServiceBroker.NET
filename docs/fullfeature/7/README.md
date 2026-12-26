# Feature 07 Specification & Execution Plan: Sagas & State Machines (`ServiceBroker.Net.Sagas`)

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/07-sagas-and-state-machines.md`](../07-sagas-and-state-machines.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Architectural Directive:** Binary backward compatibility is **not** required at this stage — always prefer the cleanest architectural design. `<EnablePackageValidation>true</EnablePackageValidation>` (self-consistency validation; no baseline version pinned) remains enabled across all **6** packable NuGet packages (`Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`, and new `Sagas`).
- **SQL Server & Broker Service Impact:** **Zero** changes to `ServiceBroker.Net.Service`, **zero** changes to the `[sb]` schema (`TopologyModel.CurrentSchemaVersion` stays `3`), **zero** changes to [`protos/servicebroker/v1/broker.proto`](../../../protos/servicebroker/v1/broker.proto), and **zero** SQL Server version drops (SQL Server 2019, 2022, 2025, and Azure SQL MI all remain supported).
- **WebUI / Live Browser E2E Scope:** Feature #07 makes **zero** changes to `ServiceBroker.Net.Service`, `monitoring.html`, or the Management REST API; **no Live Browser E2E step is required**.
- **Legal / Trademark Safety:** Zero third-party broker or framework trademarks in public APIs, XML docs, code comments, specs, or README updates.
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), single trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`).

---

## 1. Goal & Scope

Provide a strongly typed, compile-time-generic, zero-`Reflection.Emit` saga and state-machine engine in **`ServiceBroker.Net.Sagas`** that compiles down to standard `IConsumer<TMessage>` adapters on `ServiceBroker.Net.Client`, ships with an in-memory repository, and integrates seamlessly with Feature #03 scheduling (`IMessageScheduler`), Feature #02 EF Core Outbox/Inbox persistence (`ServiceBroker.Net.EntityFrameworkCore`), and Feature #01 zero-Docker testing (`ServiceBroker.Net.Testing`).

### In Scope
- **New packable NuGet `ServiceBroker.Net.Sagas` (`<MinVerTagPrefix>sagas/v</MinVerTagPrefix>`):**
  - Core state-machine model & fluent DSL: `ISagaState`, `SagaState`, `SagaEvent`, `SagaEvent<TMessage>`, `SagaSchedule<TState, TMessage>`, `BehaviorContext<TState>`, `BehaviorContext<TState, TMessage>`, `BehaviorExceptionContext<TState, TMessage, TException>`, `ServiceBrokerStateMachine<TState>`, `SagaDefinition<TState>`.
  - Lifecycle & control-flow DSL: `InstanceState`, `State`, `Event`, `Schedule`, `CompositeEvent`, `Initially`, `During`, `DuringAny`, `When`, `Ignore`, `WhenEnter`, `WhenLeave`, `WhenEnterAny`, `WhenLeaveAny`, `Finally`, `SetCompletedWhenFinalized`, `SetCompleted`, `OnUnhandledEvent`.
  - Activity pipeline: `Then`, `ThenAsync`, `Publish`, `PublishAsync`, `Send`, `SendAsync`, `Respond`, `RespondAsync`, `Schedule`, `Unschedule`, `TransitionTo`, `Finalize`, `If`, `IfElse`, `IfAsync`, `IfElseAsync`, `Switch`, `Catch<TException>`, and DI-resolved `Activity<TActivity>()` (`ISagaActivity<TState>`, `ISagaActivity<TState, TMessage>`).
  - Correlation & missing-instance policies: `CorrelateById`, `CorrelateBy` (EF Core SQL-translatable parameterized expression + cached compiled delegate for in-memory), `CorrelateByContextId`, `SelectId`, `SetSagaFactory`, `InsertOnInitial`, `OnMissingInstance` (`Discard`, `Fault`, `Execute`, `ExecuteAsync`).
  - Scheduling & stale-timeout protection: integration with Feature #03 `IMessageScheduler` / `ConsumeContext`, automatic reschedule cancellation, and token-verified stale-schedule discarding.
  - Runtime & in-memory persistence: `ISagaRepository<TState>`, `ISagaQueryRepository<TState>`, `ISagaObserver<TState>`, `SagaConcurrencyMode`, `InMemorySagaRepository<TState>` (per-`CorrelationId` locking + failure rollback snapshot), `SagaMessageDispatcher<TStateMachine, TState>`, `SagaEventConsumer<TStateMachine, TState, TMessage>`, DI/endpoint registration (`AddSagaStateMachine`, `ConfigureSaga`, `ConfigureEndpoints` support).
  - Observability: OpenTelemetry child spans (`ServiceBrokerDiagnostics.ActivitySource`), bounded-cardinality metrics on `ServiceBrokerMetrics.Meter` (`ServiceBrokerSagaMetrics`), and `[LoggerMessage]` event IDs `9001`–`9010` (`SagaLogEventIds`).
- **Minimal additive seams in `ServiceBroker.Net.Abstractions` & `ServiceBroker.Net.Client`:**
  - `SendContext.ScheduleTokenId` (optional `Guid?`) so sagas can pre-allocate schedule token IDs and stamp them into outgoing headers prior to serialization.
  - `IServiceBrokerClientServiceConfigurator.AddConsumer(Type consumerType, IConsumerDefinition? definition = null)` and `IReceiveEndpointConfigurator.ConfigureConsumer(Type consumerType)` for dynamic closed-generic saga consumer registration.
  - `IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()` so failed optimistic-concurrency attempts discard buffered `AtomicOutgoingBuffer` sends/publishes/schedules/responses before retrying.
- **EF Core Saga Repository in `ServiceBroker.Net.EntityFrameworkCore`:**
  - `EntityFrameworkSagaRepository<TState, TDbContext>` supporting `SagaConcurrencyMode.Optimistic` (bounded retry + jitter via `TimeProvider`) and `SagaConcurrencyMode.Pessimistic` (provider-agnostic `ISagaLockStrategy`: SQL Server `UPDLOCK, ROWLOCK`, PostgreSQL `FOR UPDATE`, Generic/SQLite fallback, and `AutoDetect` default).
  - Single-transaction atomicity with `InboxConsumeFilter<TDbContext>`, `OutboxMessages`, `OutboxMessageScheduler<TDbContext>`, and `SqlServerRetryingExecutionStrategy` (`EnableRetryOnFailure()`), including clean rollback + bounded retry on `SagaConcurrencyException`.
  - Model mapping helpers: `ModelBuilder.AddServiceBrokerSagaState<TState>(...)` and `SagaClassMap<TState>`.
- **`ITestHarness` Saga Integration in `ServiceBroker.Net.Testing`:**
  - `ITestHarness.GetSagaStateMachineHarness<TStateMachine, TState>()` returning `ISagaStateMachineTestHarness<TStateMachine, TState>` with event-driven (zero-polling-sleep) `Created`, `Sagas`, `ExistsAsync`, `NotExistsAsync`, `Contains`, `ContainsInState`, `ContainsInStateAsync`, `Consumed`, and `Faulted` assertions (working with both `InMemorySagaRepository<TState>` and `EntityFrameworkSagaRepository<TState, TDbContext>`).
- **Documentation & Verification:**
  - Dedicated documentation wave creating `src/ServiceBroker.Net.Sagas/README.md` and updating root, `EntityFrameworkCore`, `Testing`, `Client`, and `Abstractions` `README.md` files.
  - Unit tests (`ITestHarness` + `ManualTimeProvider` + SQLite), real SQL Server Testcontainers concurrency/atomicity/scheduling integration tests, `ArchitectureGuardTests`, all-6 Release `.nupkg` validation audit, and parallel dual read-only review.

### Out of Scope
- **Any changes to `ServiceBroker.Net.Service`, `[sb]` SQL schema, `protos/servicebroker/v1/broker.proto`, Management REST API, or `monitoring.html` WebUI** (no Live Browser E2E step required).
- **Inline state-machine `Request<TRequest, TResponse>(...)` choreography DSL** (synthetic pending/completed/faulted/timeout request sub-machines). Users can model outbound request workflows explicitly using `.Send(...)` + `.Schedule(Timeout, ...)` + `.TransitionTo(AwaitingReply)` + reply/fault events, while **inbound** Request/Response via `.Respond(...)` / `.RespondAsync(...)` **is** in scope.
- **Non-EF Core durable saga stores** (Dapper, document databases, key-value stores) — enabled cleanly for future packages by implementing `ISagaRepository<TState>` against `ServiceBroker.Net.Sagas`.
- **Saga state graph visualization / DOT export** (can be added additively later on `SagaStateMachineGraph`).

---

## 2. Acceptance Criteria (`AC-1` – `AC-18`)

1. **AC-1 (Package Isolation & Compilation Hygiene):** `ServiceBroker.Net.Sagas` builds with zero warnings (`TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, full XML docs, `RCS1060`/`IDE0130`/`IDE0161`), passes `<EnablePackageValidation>true</EnablePackageValidation>`, and has zero dependencies on EF Core, SQL/DB drivers, `ServiceBroker.Net.Testing`, `ServiceBroker.Net.Service`, or `TestBench`.
2. **AC-2 (Core State Machine Lifecycle & Transitions):** Given a `ServiceBrokerStateMachine<TState>` with `Initially`, `During`, `DuringAny`, `WhenEnter`, `WhenLeave`, `WhenEnterAny`, `WhenLeaveAny`, and `Finally`, when correlated events arrive, then states transition deterministically, `WhenLeave`/`WhenEnter`/`Finally` run in exact order only on actual state changes, chained transitions are loop-guarded (`MaxTransitionDepth = 32`), and `Version` increments on every persisted mutation.
3. **AC-3 (Fluent Activity Pipeline & Control Flow):** `Then`, `ThenAsync`, `Publish`, `PublishAsync`, `Send`, `SendAsync`, `Respond`, `RespondAsync`, `If`, `IfElse`, `IfAsync`, `IfElseAsync`, `Switch`, DI-resolved `Activity<TActivity>()`, and `Catch<TException>` execute in declared order with full `CancellationToken` propagation, ambient `CorrelationId`/`CausationId` propagation, and typed exception handling (never swallowing `OutOfMemoryException`, `OperationCanceledException` on active token, or `SagaConcurrencyException`).
4. **AC-4 (Finalization & Deletion):** Given `SetCompletedWhenFinalized()` (or custom `SetCompleted(predicate)`), when a saga transitions to `Final` (including single-event initial-to-final transitions), then the persisted row/entry is deleted from the repository so the state table does not grow unboundedly. Without `SetCompletedWhenFinalized()`, finalized instances remain persisted in `Final` state.
5. **AC-5 (Correlation & Parameterized SQL Translation):** `CorrelateById`, `CorrelateByContextId`, `SelectId`, `SetSagaFactory`, and `CorrelateBy(state => state.Prop, ctx => ctx.Message.Prop)` work identically on `InMemorySagaRepository<TState>` (cached compiled delegate) and `EntityFrameworkSagaRepository<TState, TDbContext>` (parameterized SQL `WHERE` predicate via closure box, zero `Reflection.Emit`). `Guid.Empty` from `CorrelateById` throws `SagaCorrelationException`; `null` from `CorrelateBy` message selector treats the instance as missing rather than matching `IS NULL`.
6. **AC-6 (Missing-Instance & Unhandled-Event Policies):** Events not handled in `Initially` (or with `InsertOnInitial = false`) execute the configured `OnMissingInstance` policy (`Fault` default throwing `SagaNotFoundException`, `Discard` ACKing cleanly, `Execute` / `ExecuteAsync` running custom handling such as `RespondAsync`). Correlated events arriving in a state with no handler obey `Ignore(event)` or machine-level `OnUnhandledEvent` (`Throw` default throwing `SagaUnhandledEventException` vs `Ignore` ACKing cleanly).
7. **AC-7 (`CompositeEvent` Fork-Join):** Given `CompositeEvent(() => Ready, x => x.StatusBits, EventA, EventB)` (2..31 events), receiving constituent events in any order sets their respective bitmask bits and fires `When(Ready)` exactly once when all required bits become set (duplicate constituent deliveries do not double-fire).
8. **AC-8 (Client Registration, `ConfigureEndpoints` & Assembly-Scan Safety):** `cfg.AddSagaStateMachine<TMachine, TState>()` + `cfg.ConfigureEndpoints()` binds all event adapters for the saga onto a single convention endpoint (respecting `SagaDefinition<TState>` with precedence `Global < SagaDefinition < Explicit ReceiveEndpoint`), `ep.ConfigureSaga<TMachine, TState>()` binds explicitly without creating a duplicate auto-endpoint, `cfg.AddConsumers(assembly)` never accidentally registers internal/open-generic saga adapters, and omitting a repository registration fails fast with `ServiceBrokerConfigurationException`.
9. **AC-9 (Scheduling, Rescheduling & Stale-Timeout Guard):** `Schedule(...)` schedules via Feature #03 (`ScheduleSendAsync` to the saga's own endpoint by default with `PartitionKey = CorrelationId`, or `SchedulePublishAsync` when `UsePublish = true`), stores the pre-allocated UUIDv7 `TokenId` in the saga's `Guid?` property, auto-cancels any previous token on reschedule, and stamps `"x-sb-saga-schedule-token"` in headers. `Unschedule(...)` clears the token property and calls `CancelScheduledAsync`. Late/obsolete scheduled messages whose token header no longer matches the saga's token property are discarded safely without mutating state, while manually published timeout messages without the token header still execute normally.
10. **AC-10 (`InMemorySagaRepository` Locking & Failure Rollback):** `InMemorySagaRepository<TState>` serializes concurrent events for the same `CorrelationId` (while running distinct `CorrelationId`s concurrently) and rolls back uncommitted in-memory state mutations when an activity throws.
11. **AC-11 (EF Core Optimistic & Pessimistic Concurrency):** `EntityFrameworkSagaRepository<TState, TDbContext>` resolves table/schema/column metadata dynamically via EF Core `IEntityType` + `ISqlGenerationHelper.DelimitIdentifier` with zero DB-driver dependencies. `ConcurrencyMode.Optimistic` retries `DbUpdateConcurrencyException` and initial-insert PK races up to `MaxConcurrencyRetries` with `TimeProvider`-based jitter and zero duplicate outgoing messages (`ClearBufferedOutgoing`). `ConcurrencyMode.Pessimistic` uses `ISagaLockStrategy` (`SqlServer`: `WITH (UPDLOCK, ROWLOCK)`, `Postgres`: `FOR UPDATE`, `Generic`/SQLite fallback, `AutoDetect` default).
12. **AC-12 (Atomic Saga + Outbox + Inbox + Retrying Execution Strategy):** When combined with `UseEntityFrameworkInbox<TDbContext>()` and `AddEntityFrameworkOutbox<TDbContext>()`, `InboxState`, `TState`, user domain entities, and downstream `OutboxMessage` rows (including scheduled timeouts) commit atomically in **one** domain DB transaction and roll back completely on exception. Under `EnableRetryOnFailure()` (`SqlServerRetryingExecutionStrategy`), all repository transactions run inside `CreateExecutionStrategy().ExecuteAsync(...)`, and `SagaConcurrencyException` rolls back `InboxState`/`TState`/`OutboxMessage` cleanly and retries with a fresh `ChangeTracker`.
13. **AC-13 (`ITestHarness` Saga Harness Parity):** `harness.GetSagaStateMachineHarness<TMachine, TState>()` exposes event-driven (zero-polling-sleep, wall-clock timeout) `Created`, `Sagas`, `ExistsAsync`, `NotExistsAsync`, `Contains`, `ContainsInState`, `ContainsInStateAsync`, `Consumed`, and `Faulted` probes working deterministically with both `InMemorySagaRepository<TState>` and SQLite `EntityFrameworkSagaRepository<TState, TDbContext>` under virtual `ManualTimeProvider`.
14. **AC-14 (Observability & Diagnostics):** `SagaMessageDispatcher` emits `ServiceBrokerDiagnostics.ActivitySource` child spans with bounded saga tags + sanitized exception recording, records bounded-cardinality `ServiceBrokerSagaMetrics` on `ServiceBrokerMetrics.Meter` (zero `CorrelationId` metric tags), and logs source-generated `[LoggerMessage]` events `9001`–`9010`.
15. **AC-15 (Architecture Guards):** `ArchitectureGuardTests` enforces assembly isolation and strictly acyclic layered namespace DAGs for `ServiceBroker.Net.Sagas`, `ServiceBroker.Net.EntityFrameworkCore` (zero DB-driver/Service/TestBench deps), `ServiceBroker.Net.Testing` (zero EF Core/SqlClient/Service/TestBench deps), `ServiceBroker.Net.Client`, and `ServiceBroker.Net.Abstractions`.
16. **AC-16 (Documentation Completeness):** New `src/ServiceBroker.Net.Sagas/README.md` and updated root, `EntityFrameworkCore`, `Testing`, `Client`, and `Abstractions` `README.md` files document DSL usage, concurrency modes, Outbox/Inbox atomicity, `PartitionKey = CorrelationId` ordering guidance, scheduling, and `ITestHarness` with pure LF line endings and zero third-party trademarks.
17. **AC-17 (SQL Server Integration Suite):** Real SQL Server Testcontainers `SagaSqlIntegrationTests` verifies: (a) concurrent competing events for the same `CorrelationId` under `Optimistic` concurrency with zero lost updates, (b) concurrent competing events under `Pessimistic` (`UPDLOCK, ROWLOCK`) concurrency, (c) atomic Saga + Outbox + Inbox commit & rollback, (d) `SqlServerRetryingExecutionStrategy` compatibility, (e) real SQL Server `BEGIN CONVERSATION TIMER` scheduled timeout firing & cancellation + stale-token race, (f) `CorrelateBy` SQL query translation, (g) `SetCompletedWhenFinalized` row deletion, and (h) `PartitionKey = CorrelationId` FIFO ordering.
18. **AC-18 (Release Gate, 6-Package Audit & Dual Review):** Release build, all 6 `.nupkg` packages (`Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`, `Sagas`) pass `dotnet pack --configuration Release --no-build` and `.nuspec` inspection, Release Unit + SQL Integration tests pass, and parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major).

---

## 3. Architectural Decisions & Trade-Offs (`D1` – `D10`)

### D1. Package & Dependency Topology (6 Packable Packages Total)
```mermaid
flowchart LR
    ABS["ServiceBroker.Net.Abstractions"]
    CLI["ServiceBroker.Net.Client"]
    OABS["ServiceBroker.Net.Outbox.Abstractions"]
    SAGAS["ServiceBroker.Net.Sagas (NEW)"]
    EFC["ServiceBroker.Net.EntityFrameworkCore"]
    TST["ServiceBroker.Net.Testing"]

    CLI --> ABS
    OABS --> ABS
    SAGAS --> ABS
    SAGAS --> CLI
    EFC --> ABS
    EFC --> OABS
    EFC --> CLI
    EFC --> SAGAS
    TST --> ABS
    TST --> CLI
    TST --> SAGAS
```
- **Why `EntityFrameworkCore -> Sagas` directly (no 7th `Sagas.Abstractions` package):** `ServiceBroker.Net.EntityFrameworkCore` already references `ServiceBroker.Net.Client` and `ServiceBroker.Net.Abstractions`. `ServiceBroker.Net.Sagas` adds **zero** external NuGet dependencies beyond what `Client` already brings (`Microsoft.Extensions.*`), keeps the solution at **6** cohesive NuGet packages, and gives EF Core users immediate access to `EntityFrameworkSagaRepository<TState, TDbContext>` with a single package reference. Future non-EF saga providers can reference `ServiceBroker.Net.Sagas` cleanly with zero EF Core coupling.
- **Why `Testing -> Sagas` (instead of a 7th `Sagas.Testing` package):** `ServiceBroker.Net.Testing` is exclusively a test-project dependency and already depends on `Client` + `Abstractions`. Referencing `ServiceBroker.Net.Sagas` adds zero external NuGet dependencies, avoids circular references (`Sagas` never references `Testing`), keeps package count at 6, and enables `harness.GetSagaStateMachineHarness<TMachine, TState>()` directly on `ITestHarness`. *(Trade-off flagged in Section 7 in case the user prefers a separate 7th `ServiceBroker.Net.Sagas.Testing` package.)*

### D2. Zero-`Reflection.Emit` Compile-Time-Generic DSL & Parameterized `CorrelateBy`
- `ServiceBrokerStateMachine<TState>` compiles its state/event/schedule/activity graph once in the constructor (singleton lifetime — zero per-message reflection).
- Declared `SagaState`, `SagaEvent<TMessage>`, and `SagaSchedule<TState, TMessage>` properties on the subclass are auto-initialized before user configuration runs; `Event(...)` and `Schedule(...)` attach correlation/delay metadata.
- `CorrelateBy<TProperty>(Expression<Func<TState, TProperty>> stateProperty, Func<ConsumeContext<TMessage>, TProperty> messageSelector)` constructs a SQL-translatable `Expression<Func<TState, bool>>` using a `ParameterBox<TProperty>` closure (`s => stateProperty(s) == box.Value`) so EF Core emits **parameterized SQL** (`WHERE [s].[ExternalId] = @__Value_0`, preventing SQL plan-cache pollution) while `InMemorySagaRepository` evaluates a cached `stateProperty.Compile()` delegate with zero per-message compilation.
- `TState` does **not** require a `new()` generic constraint so sagas with custom factories (`SetSagaFactory`) or non-default constructors work seamlessly; default instantiation via `Activator.CreateInstance<TState>()` is validated eagerly at state-machine compilation time if an initial event omits `SetSagaFactory`.
- `CompositeEvent` tracks 2..31 constituent events via an `int` bitmask property on `TState`, firing the composite behavior strictly on the incomplete-to-complete transition.

### D3. Client Registration, Consumer Adapters & `ConfigureEndpoints()` Seam
- Add two small additive methods to `ServiceBroker.Net.Client`:
  - `IServiceBrokerClientServiceConfigurator.AddConsumer(Type consumerType, IConsumerDefinition? definition = null)`
  - `IReceiveEndpointConfigurator.ConfigureConsumer(Type consumerType)`
- Each subscribed event `TMessage` on `TStateMachine` binds a closed-generic `internal sealed class SagaEventConsumer<TStateMachine, TState, TMessage> : IConsumer<TMessage>`.
  - Because it is an open generic type definition (`IsGenericTypeDefinition == true`) in `ServiceBroker.Net.Sagas`, `AddConsumers(Assembly)` never discovers or collides with it.
  - All event consumer adapters for a saga share the same convention endpoint name (default derived from `TStateMachine` by stripping the `"StateMachine"` suffix and kebab-casing, e.g., `OrderStateMachine` -> `"order"`, or overridden by `SagaDefinition<TState>.EndpointName`) via an internal `SagaEventConsumerDefinition : IConsumerDefinition`, with `SagaDefinition.ConfigureSaga(ep)` invoked once per endpoint.
  - Result: `cfg.AddSagaStateMachine<OrderStateMachine, OrderState>()` + `cfg.ConfigureEndpoints()` creates **one** shared receive endpoint for all saga events with full `Global < SagaDefinition < Explicit ReceiveEndpoint` precedence, while `ep.ConfigureSaga<OrderStateMachine, OrderState>()` binds explicitly without creating duplicate endpoints.
- Registering a saga without calling `.InMemoryRepository()` or `.EntityFrameworkRepository<TDbContext>()` fails fast in `ConfigurePostRegistration` with `ServiceBrokerConfigurationException`.

### D4. Repository Unit-of-Work, Concurrency Modes & Atomic Outbox/Inbox Integration
- `ISagaRepository<TState>` encapsulates load/create, locking, execution, save/delete, and concurrency retries via `SendAsync<TMessage>(...)` rather than leaky CRUD calls.
- **Zero-Duplicate-Outgoing Retry Seam (`IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()`):**
  - `MessageDispatcher` attaches the current attempt's `AtomicOutgoingBuffer` to `ConsumeContextAccessor` for the duration of `ExecuteWithConsumePipelineAsync` and restores it in `finally`.
  - **Without `InboxConsumeFilter` (`ownsTransaction == true`):** `EntityFrameworkSagaRepository` executes its bounded optimistic retry loop (`MaxConcurrencyRetries`, default `5`, with exponential jitter via `TimeProvider`) inside `dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`. On `DbUpdateConcurrencyException` or initial-insert PK unique violation (`EfCoreUniqueConstraintDetector`), it rolls back its owned transaction, clears `ChangeTracker`, calls `outgoingScope.ClearBufferedOutgoing()`, delays with jitter via `TimeProvider`, and retries cleanly.
  - **With `InboxConsumeFilter<TDbContext>` (`ownsTransaction == false`):** `EntityFrameworkSagaRepository` detects `dbContext.Database.CurrentTransaction != null` and participates in `InboxConsumeFilter`'s open transaction (zero nested `BeginTransactionAsync`/`CommitAsync`/`CreateExecutionStrategy`). `InboxState`, `TState`, domain entities, and `OutboxMessage` rows (captured by `EfCoreBrokerOutgoingSink`) commit in **one** SQL transaction. On `DbUpdateConcurrencyException` or PK insert race, `EntityFrameworkSagaRepository` throws `SagaConcurrencyException` (carrying `MaxConcurrencyRetries`, `RetryBaseDelay`, `RetryMaxDelay`). `InboxConsumeFilter` rolls back the entire transaction (`InboxState` + `TState` + `OutboxMessage`), clears `ChangeTracker`, calls `outgoingScope.ClearBufferedOutgoing()`, waits bounded jitter via `TimeProvider`, and retries cleanly inside `CreateExecutionStrategy().ExecuteAsync(...)`.
- **Pessimistic Locking (`ConcurrencyMode.Pessimistic`):**
  - Provider-agnostic `ISagaLockStrategy` (zero DB-driver package dependencies; resolves table/schema/column names from EF Core `IEntityType` + `ISqlGenerationHelper.DelimitIdentifier`):
    - `SqlServerSagaLockStrategy`: `SELECT ... FROM [schema].[Table] WITH (UPDLOCK, ROWLOCK) WHERE [CorrelationId] = @p0` via tracked `FromSqlRaw`.
    - `PostgresSagaLockStrategy`: `SELECT ... FROM "schema"."Table" WHERE "CorrelationId" = @p0 FOR UPDATE` via tracked `FromSqlRaw`.
    - `GenericSagaLockStrategy`: EF Core LINQ lookup + optimistic `Version` guard (for SQLite/other providers).
    - `AutoDetectSagaLockStrategy` (default): inspects `dbContext.Database.ProviderName`.
  - For `CorrelateBy` under `Pessimistic`: queries matching `CorrelationId` via SQL expression, locks row via `ISagaLockStrategy`, and re-verifies the compiled predicate on the locked entity. Initial-insert PK races fall back to the same bounded retry loop.

### D5. Scheduling, Rescheduling & Stale-Timeout Protection
- Add optional `public Guid? ScheduleTokenId { get; set; }` to `SendContext` (`ServiceBroker.Net.Abstractions`). `ConsumerOutgoingDispatch`, `BrokerEnvelopePreparer`, and `OutgoingMessageDispatcher` honor it when non-null (throwing `ArgumentException` for `Guid.Empty`, otherwise generating `Guid.CreateVersion7()`). Zero `ServiceBroker.Net.Service` or `broker.proto` changes.
- `.Schedule(timeout, ...)`:
  1. If `timeout` already has a non-null token on `ctx.Saga`, cancels the prior token best-effort (`CancelScheduledAsync(oldToken)`).
  2. Pre-allocates `Guid tokenId = Guid.CreateVersion7()`, sets `sendCtx.ScheduleTokenId = tokenId`, stamps header `"x-sb-saga-schedule-token"` = `tokenId.ToString("D")`, propagates `CorrelationId = ctx.Saga.CorrelationId`, and sets `PartitionKey = ctx.Saga.CorrelationId.ToString("D")` (when `UsePartitionKey == true`).
  3. Defaults to point-to-point `ScheduleSendAsync(currentEndpointName, ...)` (avoiding unintended multicast fan-out) or `DestinationEndpoint` if configured, or `SchedulePublishAsync(...)` when `UsePublish = true`.
  4. Persists `handle.TokenId` onto the saga's `Guid?` token property.
- `.Unschedule(timeout)`: clears the `Guid?` token property to `null` and cancels via scoped `IMessageScheduler` (activating `OutboxMessageScheduler`'s cancellation path when `UseBusOutbox()` is enabled, or `ConsumeContext.CancelScheduledAsync` otherwise).
- **Stale-Schedule Guard:** When `timeout.Received` arrives carrying `"x-sb-saga-schedule-token"`, `SagaMessageDispatcher` compares it against the saga's current token property. On mismatch (unscheduled or rescheduled race), the stale message is ignored cleanly (`EventId 9006` + `servicebroker.sagas.stale_schedules_ignored` metric). On match, the token property is cleared right before invoking the `When(timeout.Received)` activities. Default missing-instance policy for schedule events is `Discard` (late timeout after finalization is harmless).

### D6. `ITestHarness` Saga Harness (Event-Driven, Zero Polling)
- `ISagaObserver<TState>` is notified by `SagaMessageDispatcher` after every committed create/transition/update/finalize.
- `AddServiceBrokerTestHarness` registers open-generic `ISagaObserver<>` -> `HarnessSagaObserver<>` backed by singleton `SagaHarnessRegistry`.
- `ITestHarness.GetSagaStateMachineHarness<TStateMachine, TState>()` uses `SagaHarnessRegistry` for instant `TaskCompletionSource` wakeups (wall-clock `TestHarnessOptions.TestTimeout`, never deadlocking under frozen `ManualTimeProvider`), `ISagaQueryRepository<TState>` (via `IServiceScopeFactory`) for live state queries across both `InMemorySagaRepository` and `EntityFrameworkSagaRepository`, and `Consumed`/`Faulted` filtered to `SagaEventConsumer<TStateMachine, TState, *>`.

### D7. EF Core Saga Schema & Mapping
- `modelBuilder.AddServiceBrokerSagaState<TState>(Action<SagaModelOptions<TState>>? configure = null)` and abstract `SagaClassMap<TState> : IEntityTypeConfiguration<TState>`:
  - PK: `CorrelationId` (`ValueGeneratedNever()`)
  - `CurrentState`: required, `MaxLength(64)` (configurable via `CurrentStateMaxLength`)
  - `Version`: required, `IsConcurrencyToken()` (works natively on SQL Server, PostgreSQL, SQLite)
  - Index: `IX_{TableName}_CurrentState` on `(CurrentState)`
  - Eager in-memory model validation throws actionable `ServiceBrokerConfigurationException` if `TState` is not mapped on `TDbContext`.

### D8. OpenTelemetry, Metrics & Structured Logging (`9001`–`9010`)
- Spans use `ServiceBrokerDiagnostics.ActivitySource` (`"ServiceBroker.Net"`), `ActivityKind.Internal`, name `"saga {StateMachineName} {EventName}"`.
- Metrics attach directly to `ServiceBrokerMetrics.Meter` (`"ServiceBroker.Net"`) with bounded tags only (`servicebroker.saga.machine`, `servicebroker.saga.event`, `servicebroker.saga.state.from`, `servicebroker.saga.state.to`, `servicebroker.saga.outcome` — never `CorrelationId`):
  - `servicebroker.sagas.started`, `servicebroker.sagas.transitions`, `servicebroker.sagas.finalized`, `servicebroker.sagas.concurrency_conflicts`, `servicebroker.sagas.stale_schedules_ignored`, `servicebroker.sagas.unhandled_events`, `servicebroker.sagas.duration` (`Histogram<double>`, `ms`).
- `SagaLogEventIds`: `9001`–`9010` via `[LoggerMessage]` source generation in `SagaRuntimeLog`.

### D9. `InMemorySagaRepository<TState>` Concurrency & Atomicity
- Per-`CorrelationId` reference-counted `SemaphoreSlim` serializes competing events for the same saga while allowing full parallelism across distinct `CorrelationId`s.
- Takes a JSON snapshot (configurable via `InMemorySagaRepositoryOptions.CloneOnRead = true`) before invoking behavior and restores the pre-attempt snapshot on exception so failed transitions leave zero partial mutations in memory.

### D10. Inbound `Respond`/`RespondAsync` In-Scope; Inline Outbound `Request(...)` Deferred
- Sagas can reply directly to `IRequestClient<TRequest>` callers via `.Respond(...)` / `.RespondAsync(...)` (including from `OnMissingInstance(m => m.ExecuteAsync(...))`).
- Synthetic outbound `Request<TReq, TRes>(...)` sub-machine DSL is deferred out of scope to keep the core engine lean, transparent, and easy to reason about.

---

## 4. Public Usage Example

```csharp
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

public sealed class OrderState : ISagaState
{
    public Guid CorrelationId { get; set; }
    public string CurrentState { get; set; } = string.Empty;
    public int Version { get; set; }
    public Guid? PaymentTimeoutTokenId { get; set; }
    public decimal TotalAmount { get; set; }
}

public sealed class OrderStateMachine : ServiceBrokerStateMachine<OrderState>
{
    public SagaState AwaitingPayment { get; private set; } = null!;
    public SagaState Paid { get; private set; } = null!;
    public SagaEvent<OrderSubmitted> OrderSubmitted { get; private set; } = null!;
    public SagaEvent<PaymentReceived> PaymentReceived { get; private set; } = null!;
    public SagaSchedule<OrderState, PaymentExpired> PaymentTimeout { get; private set; } = null!;

    public OrderStateMachine()
    {
        InstanceState(x => x.CurrentState);
        Event(() => OrderSubmitted, x => x.CorrelateById(c => c.Message.OrderId));
        Event(() => PaymentReceived, x => x.CorrelateById(c => c.Message.OrderId));
        Schedule(() => PaymentTimeout, x => x.PaymentTimeoutTokenId, s => s.Delay = TimeSpan.FromMinutes(15));

        Initially(
            When(OrderSubmitted)
                .Then(ctx => ctx.Saga.TotalAmount = ctx.Message.Total)
                .Schedule(PaymentTimeout, ctx => new PaymentExpired(ctx.Saga.CorrelationId))
                .TransitionTo(AwaitingPayment));

        During(AwaitingPayment,
            When(PaymentReceived)
                .Unschedule(PaymentTimeout)
                .TransitionTo(Paid)
                .Finalize());

        SetCompletedWhenFinalized();
    }
}

builder.Services.AddServiceBrokerClient(bus =>
{
    bus.UseGrpc("https://localhost:5001");
    bus.AddEntityFrameworkOutbox<AppDbContext>(outbox => outbox.UseBusOutbox());
    bus.UseEntityFrameworkInbox<AppDbContext>();

    bus.AddSagaStateMachine<OrderStateMachine, OrderState>()
        .EntityFrameworkRepository<OrderState, AppDbContext>(repo =>
        {
            repo.ConcurrencyMode = SagaConcurrencyMode.Optimistic;
        });

    bus.ConfigureEndpoints();
});
```

---

## 5. Public Contracts, DI Lifetimes, Event IDs, Metrics & Namespace DAGs

### `ServiceBroker.Net.Abstractions` (Additive)
- `ServiceBroker.Net.Protocol.SendContext`:
  - `public Guid? ScheduleTokenId { get; set; }`

### `ServiceBroker.Net.Client` (Additive)
- `ServiceBroker.Net.Client.Configuration.IServiceBrokerClientServiceConfigurator`:
  - `void AddConsumer(Type consumerType, IConsumerDefinition? definition = null);`
- `ServiceBroker.Net.Client.Configuration.IReceiveEndpointConfigurator`:
  - `IReceiveEndpointConfigurator ConfigureConsumer(Type consumerType);`
- `ServiceBroker.Net.Client.Extensibility.IBrokerConsumeOutgoingScope`:
  - `void ClearBufferedOutgoing();`

### `ServiceBroker.Net.Sagas` (New Package)
- **Root (`ServiceBroker.Net.Sagas`):**
  - `ISagaState` (`Guid CorrelationId { get; set; }`, `string CurrentState { get; set; }`, `int Version { get; set; }`)
  - `SagaState` (`string Name`, `IEquatable<SagaState>`)
  - `SagaEvent` (`string Name`), `SagaEvent<TMessage> : SagaEvent`
  - `SagaSchedule<TState, TMessage>` (`string Name`, `SagaEvent<TMessage> Received`, `TimeSpan? Delay`)
  - `BehaviorContext<TState>` (`TState Saga`, `ConsumeContext ConsumeContext`, `IServiceProvider Services`, `CancellationToken CancellationToken`)
  - `BehaviorContext<TState, TMessage> : BehaviorContext<TState>` (`TMessage Message`, `new ConsumeContext<TMessage> ConsumeContext`)
  - `BehaviorExceptionContext<TState, TMessage, TException> : BehaviorContext<TState, TMessage>` (`TException Exception`)
  - `ServiceBrokerStateMachine<TState>` (`Initial`, `Final`, `InstanceState`, `State`, `Event`, `Schedule`, `CompositeEvent`, `Initially`, `During`, `DuringAny`, `When`, `Ignore`, `WhenEnter`, `WhenLeave`, `WhenEnterAny`, `WhenLeaveAny`, `Finally`, `SetCompletedWhenFinalized`, `SetCompleted`, `OnUnhandledEvent`)
  - `SagaDefinition<TState>` (`EndpointName`, `ConcurrentMessageLimit`, `PublishFaults`, `protected virtual void ConfigureSaga(IReceiveEndpointConfigurator)`)
  - `SagaConcurrencyMode` (`Optimistic = 0`, `Pessimistic = 1`), `UnhandledEventBehavior` (`Throw = 0`, `Ignore = 1`), `[Flags] CompositeEventOptions` (`None = 0`, `IncludeInitial = 1`)
  - `ServiceBrokerSagaConfiguratorExtensions`:
    - `ISagaRegistrationConfigurator<TState> AddSagaStateMachine<TStateMachine, TState>(this IServiceBrokerClientConfigurator cfg)`
    - `ISagaRegistrationConfigurator<TState> AddSagaStateMachine<TStateMachine, TState, TDefinition>(this IServiceBrokerClientConfigurator cfg)`
    - `ISagaRegistrationConfigurator<TState> InMemoryRepository<TState>(this ISagaRegistrationConfigurator<TState> cfg, Action<InMemorySagaRepositoryOptions>? configure = null)`
  - `ServiceBrokerSagaEndpointExtensions`:
    - `IReceiveEndpointConfigurator ConfigureSaga<TStateMachine, TState>(this IReceiveEndpointConfigurator endpoint)`
- **`ServiceBroker.Net.Sagas.Activities`:** `ISagaActivity<TState>`, `ISagaActivity<TState, TMessage>`, `IEventActivityBinder<TState>`, `EventActivityBinder<TState>`, `EventActivityBinder<TState, TMessage>`, `ExceptionActivityBinder<TState, TMessage, TException>`, `ISwitchActivityConfigurator<TState, TMessage, TKey>`
- **`ServiceBroker.Net.Sagas.Configuration`:** `ISagaRegistrationConfigurator<TState>`, `IEventCorrelationConfigurator<TState, TMessage>`, `IMissingInstanceConfigurator<TState, TMessage>`, `ISagaScheduleConfigurator<TState, TMessage>`
- **`ServiceBroker.Net.Sagas.Persistence`:** `ISagaRepository<TState>`, `ISagaQueryRepository<TState>`, `ISagaObserver<TState>`, `SagaCorrelationPlan<TState, TMessage>`, `SagaInstanceContext<TState, TMessage>`, `SagaExecutionResult`, `InMemorySagaRepositoryOptions`, `InMemorySagaRepository<TState>`
- **`ServiceBroker.Net.Sagas.Exceptions`:** `SagaException : ServiceBrokerException`, `SagaNotFoundException`, `SagaConcurrencyException`, `SagaUnhandledEventException`, `SagaCorrelationException`
- **`ServiceBroker.Net.Sagas.Diagnostics`:** `SagaHeaders` (`ScheduleTokenId = "x-sb-saga-schedule-token"`), `SagaLogEventIds` (`9001`–`9010`), `ServiceBrokerSagaDiagnostics`, `ServiceBrokerSagaMetrics`

### `ServiceBroker.Net.EntityFrameworkCore` (Additions)
- **Root (`ServiceBroker.Net.EntityFrameworkCore`):** `EntityFrameworkSagaConfiguratorExtensions.EntityFrameworkRepository<TState, TDbContext>(this ISagaRegistrationConfigurator<TState> cfg, Action<IEfCoreSagaRepositoryConfigurator>? configure = null)`
- **`ServiceBroker.Net.EntityFrameworkCore.Configuration`:** `SagaModelOptions<TState>`, `SagaModelBuilderExtensions.AddServiceBrokerSagaState<TState>(...)`, `SagaClassMap<TState>`, `SagaLockStrategyKind`, `EfCoreSagaRepositoryOptions`, `IEfCoreSagaRepositoryConfigurator`
- **`ServiceBroker.Net.EntityFrameworkCore.Locking`:** `ISagaLockStrategy`, `SqlServerSagaLockStrategy`, `PostgresSagaLockStrategy`, `GenericSagaLockStrategy`, `AutoDetectSagaLockStrategy`
- **`ServiceBroker.Net.EntityFrameworkCore.Stores`:** `EntityFrameworkSagaRepository<TState, TDbContext>`

### `ServiceBroker.Net.Testing` (Additions)
- **Root (`ServiceBroker.Net.Testing`):** `ISagaProbeList<TState>`, `ISagaStateMachineTestHarness<TStateMachine, TState>`, `ITestHarness.GetSagaStateMachineHarness<TStateMachine, TState>()`

### DI Lifetimes (`ValidateScopes` / `ValidateOnBuild` Safe)
| Service | Lifetime | Notes |
| :--- | :--- | :--- |
| `TStateMachine` & compiled `SagaStateMachineGraph<TStateMachine, TState>` | `Singleton` | Stateless compiled definition; constructed once. |
| `SagaMessageDispatcher<TStateMachine, TState>` | `Singleton` | Resolves scoped `ISagaRepository<TState>` & `ISagaActivity` per message via `scopedProvider`. |
| `SagaEventConsumer<TStateMachine, TState, TMessage>` | `Scoped` | Fresh instance per delivery inside `MessageDispatcher`'s `AsyncServiceScope`. |
| `InMemorySagaStore<TState>` | `Singleton` | Thread-safe store with per-`CorrelationId` locks. |
| `InMemorySagaRepository<TState>` | `Scoped` | Wraps singleton `InMemorySagaStore<TState>` + scoped `IBrokerConsumeOutgoingScope`. |
| `EfCoreSagaRepositoryOptions<TState, TDbContext>` & `SagaLockStrategyRegistration<TState, TDbContext>` | `Singleton` | Validated eagerly at registration; stateless lock strategy. |
| `EntityFrameworkSagaRepository<TState, TDbContext>` | `Scoped` | Uses scoped `TDbContext` (zero captive `DbContext`). Also registered as `ISagaQueryRepository<TState>`. |
| `SagaHarnessRegistry` & `HarnessSagaObserver<TState>` | `Singleton` | Registered by `AddServiceBrokerTestHarness` for zero-polling test probes. |

### Layered Namespace DAGs (Strictly Acyclic)
- **`ServiceBroker.Net.Sagas`:**
  - `Exceptions` -> `[]`
  - `Diagnostics` -> `[]`
  - `Activities` -> `[Exceptions, Diagnostics]`
  - `Configuration` -> `[Exceptions, Diagnostics, Activities]`
  - `Persistence` -> `[Exceptions, Diagnostics, Configuration]`
  - `Runtime` -> `[Exceptions, Diagnostics, Activities, Configuration, Persistence]`
  - `ServiceBroker.Net.Sagas` (root) -> `[Exceptions, Diagnostics, Activities, Configuration, Persistence, Runtime]`
  *(Child namespaces never import `ServiceBroker.Net.Sagas` explicitly; core types like `ISagaState` in root are resolved via C# parent-namespace scoping.)*
- **`ServiceBroker.Net.EntityFrameworkCore`:** **Zero** new namespaces and **zero** DAG edge changes (`Entities -> []`, `Configuration -> [Entities]`, `Locking -> [Entities]`, `Stores -> [Entities, Configuration, Locking]`, `Runtime -> [Entities, Configuration, Locking, Stores]`, root -> `[Configuration, Locking, Stores, Runtime]`).

---

## 6. Execution Rules, 7-Wave Plan & Risk Matrix

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–6 run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (plus `dotnet pack` in Waves 1–4, LF/BOM/trademark/link checks in Wave 5, and SQL integration tests in Wave 6).
3. **Final Gate & Parallel Dual Review (Wave 7):** Release build + all-**6** `.nupkg` validation audit, Release unit + SQL integration tests, parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure. (No browser E2E step — WebUI is untouched.)
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-seams-sagas-scaffold-and-core-dsl.md`](./wave-1-seams-sagas-scaffold-and-core-dsl.md) | `dotnet-implementer` (sequential) | Additive `Abstractions`/`Client` seams, `ServiceBroker.Net.Sagas` scaffold, exceptions, diagnostics, core DSL, correlation expression builder, `SagaDslCompilationTests`. | Restore + Format + Build + Pack (`Abstractions`, `Client`, `Sagas`) + Unit |
| **Wave 2** | [`wave-2-runtime-dispatcher-scheduling-and-inmemory-repository.md`](./wave-2-runtime-dispatcher-scheduling-and-inmemory-repository.md) | `dotnet-implementer` (sequential) | `SagaMessageDispatcher`, scheduling + stale-token guard, `InMemorySagaRepository`, `SagaEventConsumer` + `ConfigureEndpoints`, `SagaRuntimeAndInMemoryTests`. | Format + Build + Pack (`Sagas`) + Unit |
| **Wave 3** | [`wave-3-efcore-saga-repository-locking-and-outbox-atomicity.md`](./wave-3-efcore-saga-repository-locking-and-outbox-atomicity.md) | `dotnet-implementer` (sequential) | `EntityFrameworkSagaRepository`, `ISagaLockStrategy`, `InboxConsumeFilter` concurrency retry, `SagaClassMap`/`AddServiceBrokerSagaState`, `EntityFrameworkSagaRepositoryTests`. | Restore + Format + Build + Pack (`EntityFrameworkCore`) + Unit |
| **Wave 4** | [`wave-4-testing-harness-saga-integration.md`](./wave-4-testing-harness-saga-integration.md) | `dotnet-implementer` (sequential) | `ITestHarness.GetSagaStateMachineHarness`, event-driven `SagaProbeList`, `HarnessSagaObserver`, `SagaTestHarnessTests`. | Restore + Format + Build + Pack (`Testing`) + Unit |
| **Wave 5** | [`wave-5-documentation-and-readme-updates.md`](./wave-5-documentation-and-readme-updates.md) | `dotnet-implementer` (sequential) | Complete `ServiceBroker.Net.Sagas/README.md` + update root, `EntityFrameworkCore`, `Testing`, `Client`, and `Abstractions` `README.md` files. | LF/BOM/Trademark/Link check + Format + Build |
| **Wave 6** | [`wave-6-sql-integration-tests-and-architecture-guards.md`](./wave-6-sql-integration-tests-and-architecture-guards.md) | `dotnet-implementer` (sequential) | `ArchitectureGuardTests` for `Sagas` + real SQL Server Testcontainers `SagaSqlIntegrationTests` (8 scenarios). | Format + Build + Unit + SQL Integration |
| **Wave 7** | [`wave-7-release-gate-packaging-audit-and-dual-review.md`](./wave-7-release-gate-packaging-audit-and-dual-review.md) | Gate + Dual Reviewers (read-only) | Release gate + all-6 `.nupkg` audit, Release unit + SQL integration tests, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (max 3 fix rounds), status closure. | Full Release Gate + Dual `PASS` |

### Key Risks & Mitigations
| Risk | Mitigation |
| :--- | :--- |
| Duplicate outgoing messages when optimistic concurrency retries | `IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()` clears `AtomicOutgoingBuffer` on retry when repository owns the tx; when `InboxConsumeFilter` owns the tx, full DB rollback + `ChangeTracker.Clear()` discards uncommitted `OutboxMessage` rows before retry. |
| Late/obsolete scheduled timeout corrupting saga state after `Unschedule` or reschedule | Pre-allocated UUIDv7 `SendContext.ScheduleTokenId` stamped into `"x-sb-saga-schedule-token"` header; `SagaMessageDispatcher` verifies against `TState` token property and discards mismatches cleanly (`EventId 9006`). |
| `AddConsumers(Assembly)` accidentally binding internal saga consumer adapters | `SagaEventConsumer<TStateMachine, TState, TMessage>` is an open generic type definition (`IsGenericTypeDefinition == true`), ignored by assembly scanning. |
| `ConfigureEndpoints()` creating N separate queues for N saga events | `SagaEventConsumerDefinition` assigns the single saga convention endpoint name (or `SagaDefinition<TState>.EndpointName`) to all event adapters of a saga and applies `SagaDefinition.ConfigureSaga(ep)` once. |
| SQL plan-cache bloat or `Reflection.Emit` fragility in `CorrelateBy` | Closure-captured `ParameterBox<TProperty>` produces parameterized EF Core SQL (`@__Value_0`) with zero `Reflection.Emit`, and a cached compiled getter for `InMemorySagaRepository`. |
| `InboxConsumeFilter` + `SqlServerRetryingExecutionStrategy` conflict | `EntityFrameworkSagaRepository` detects `dbContext.Database.CurrentTransaction != null` and participates in the outer transaction without nesting `CreateExecutionStrategy()` or `BeginTransactionAsync()`. |
| Frozen `ManualTimeProvider` deadlocking saga test probes | `SagaProbeList<TState>` mirrors `MessageProbeListBase<T>`: event-driven `ISagaObserver<TState>` wakeups with wall-clock `TimeProvider.System` timeout. |

---

## 7. Open Decisions to Confirm Before Implementation

1. **`ITestHarness` Saga Placement (`Testing -> Sagas` vs 7th `ServiceBroker.Net.Sagas.Testing` package):**
   - **Recommended:** Reference `ServiceBroker.Net.Sagas` from `ServiceBroker.Net.Testing` (keeps the exact **6** packable packages, adds zero external NuGet dependencies, and provides `harness.GetSagaStateMachineHarness<TMachine, TState>()` directly on `ITestHarness`).
   - **Alternative:** Create a 7th packable NuGet `ServiceBroker.Net.Sagas.Testing` referencing both `Sagas` and `Testing` if you want `ServiceBroker.Net.Testing` completely unaware of sagas.
2. **Default `OnUnhandledEvent` Behavior (`Throw` vs `Ignore`):**
   - **Recommended:** Default `UnhandledEventBehavior.Throw` (throws `SagaUnhandledEventException`, allowing Tier 1/2 retries for out-of-order arrivals and surfacing bugs loudly, with explicit per-state `Ignore(event)` or machine-level `OnUnhandledEvent(UnhandledEventBehavior.Ignore)`). Confirm if you prefer `Ignore` as the default instead.
3. **Default `Schedule` Routing (`ScheduleSendAsync` to saga's own endpoint vs `SchedulePublishAsync`):**
   - **Recommended:** Default point-to-point `ScheduleSendAsync` to the saga's own endpoint (`UsePublish = false`) with `PartitionKey = CorrelationId` (eliminates unintended fan-out and preserves per-saga FIFO), with opt-in `s.UsePublish = true` or `s.DestinationEndpoint = "..."`. Confirm if you prefer `SchedulePublishAsync` as the default instead.
