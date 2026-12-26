# Wave 1 — Additive Seams, `ServiceBroker.Net.Sagas` Scaffold & Core DSL

## Goal

Introduce the minimal additive seams in `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client`, scaffold the new packable `ServiceBroker.Net.Sagas` library, and implement the core state-machine primitives, exceptions, diagnostics, fluent DSL, activity binder nodes, and parameterized `CorrelateBy` expression builder with zero runtime/EF/Testing changes yet.

---

## 1. Modified Files (12)

### Solution & Build Files (3)
1. **`Directory.Build.props`**
   - Add `<MinVerVersionOverride Condition="'$(SagasMinVerVersionOverride)' != '' and '$(MSBuildProjectName)' == 'ServiceBroker.Net.Sagas'">$(SagasMinVerVersionOverride)</MinVerVersionOverride>`.
2. **`ServiceBroker.Net.slnx`**
   - Add `<Project Path="src/ServiceBroker.Net.Sagas/ServiceBroker.Net.Sagas.csproj" />`.
3. **`src/ServiceBroker.Net.Tests/ServiceBroker.Net.Tests.csproj`**
   - Add `<ProjectReference Include="..\ServiceBroker.Net.Sagas\ServiceBroker.Net.Sagas.csproj" />`.

### `ServiceBroker.Net.Abstractions` (1)
4. **`src/ServiceBroker.Net.Abstractions/Protocol/SendContext.cs`**
   - Add optional `public Guid? ScheduleTokenId { get; set; }` so callers (such as sagas) can pre-allocate the schedule token identifier and stamp it into outgoing headers before serialization.

### `ServiceBroker.Net.Client` (8)
5. **`src/ServiceBroker.Net.Client/Configuration/IServiceBrokerClientServiceConfigurator.cs`**
   - Add `void AddConsumer(Type consumerType, IConsumerDefinition? definition = null);`.
6. **`src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs`**
   - Implement `AddConsumer(Type consumerType, IConsumerDefinition? definition = null)` delegating to the same registration path used by `AddConsumer<TConsumer>()`, validating non-null concrete non-abstract non-open-generic `IConsumer<>` implementation.
7. **`src/ServiceBroker.Net.Client/Configuration/IReceiveEndpointConfigurator.cs`**
   - Add `IReceiveEndpointConfigurator ConfigureConsumer(Type consumerType);`.
8. **`src/ServiceBroker.Net.Client/Configuration/ReceiveEndpointConfigurator.cs`**
   - Implement `ConfigureConsumer(Type consumerType)` reusing existing generic/type consumer binding logic.
9. **`src/ServiceBroker.Net.Client/Extensibility/IBrokerConsumeOutgoingScope.cs`**
   - Add `void ClearBufferedOutgoing();` so failed optimistic-concurrency attempts discard buffered sends, publishes, schedules, and responses before retrying.
10. **`src/ServiceBroker.Net.Client/Runtime/ConsumeContextAccessor.cs`**
    - Track the active `AtomicOutgoingBuffer?` and implement `ClearBufferedOutgoing()` (no-op when `null`), plus helper `PushOutgoingBuffer(AtomicOutgoingBuffer)` returning an `IDisposable` restore scope.
11. **`src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs`**
    - Attach the current attempt's `AtomicOutgoingBuffer` to `ConsumeContextAccessor` for the duration of `ExecuteWithConsumePipelineAsync` and restore it in `finally`.
12. **`src/ServiceBroker.Net.Client/Runtime/ConsumerOutgoingDispatch.cs`**, **`src/ServiceBroker.Net.Client/Runtime/OutgoingMessageDispatcher.cs`**, and **`src/ServiceBroker.Net.Client/Runtime/BrokerEnvelopePreparer.cs`**
    - Honor `prepared.Context.ScheduleTokenId` when non-null: throw `ArgumentException` if `Guid.Empty`, otherwise use it as the schedule token ID instead of generating a new `Guid.CreateVersion7()`.

> Note: Keep `ServiceBroker.Net.Client`'s internal namespace DAG strictly acyclic (do **not** add `using ServiceBroker.Net.Client;` inside `Client/Runtime/`).

---

## 2. New Project & Files in `src/ServiceBroker.Net.Sagas/`

### Project & Package README (2)
1. **`src/ServiceBroker.Net.Sagas/ServiceBroker.Net.Sagas.csproj`**
   - `<PackageId>ServiceBroker.Net.Sagas</PackageId>`
   - `<Description>Strongly typed, compile-time-generic saga and state machine engine for ServiceBroker.NET.</Description>`
   - `<IsPackable>true</IsPackable>`, `<EnablePackageValidation>true</EnablePackageValidation>`, `<GenerateDocumentationFile>true</GenerateDocumentationFile>`, `<PackageReadmeFile>README.md</PackageReadmeFile>`, `<MinVerTagPrefix>sagas/v</MinVerTagPrefix>`
   - `<ProjectReference>` only to `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` (zero EF Core, SQL, DB driver, `Testing`, `Service`, or `TestBench` references).
   - `<PackageReference Include="MinVer" PrivateAssets="All" />`
   - `<InternalsVisibleTo>` for `ServiceBroker.Net.EntityFrameworkCore`, `ServiceBroker.Net.Testing`, and `ServiceBroker.Net.Tests`.
2. **`src/ServiceBroker.Net.Sagas/README.md`**
   - Minimal valid placeholder README so `dotnet pack` succeeds in Wave 1 (completed in Wave 5).

### `Exceptions/` (5) — namespace `ServiceBroker.Net.Sagas.Exceptions` (edges: `[]`)
- `SagaException.cs` (base exception deriving from `ServiceBrokerException`)
- `SagaNotFoundException.cs`
- `SagaConcurrencyException.cs` (carries `MaxConcurrencyRetries`, `RetryBaseDelay`, `RetryMaxDelay`)
- `SagaUnhandledEventException.cs`
- `SagaCorrelationException.cs`

### `Diagnostics/` (5) — namespace `ServiceBroker.Net.Sagas.Diagnostics` (edges: `[]`)
- `SagaHeaders.cs` (`public const string ScheduleTokenId = "x-sb-saga-schedule-token";`)
- `SagaLogEventIds.cs` (event IDs `9001`–`9010`)
- `ServiceBrokerSagaDiagnostics.cs` (child spans on `ServiceBrokerDiagnostics.ActivitySource`, `ActivityKind.Internal`, name `"saga {StateMachineName} {EventName}"`, bounded tags only)
- `ServiceBrokerSagaMetrics.cs` (instruments on `ServiceBrokerMetrics.Meter`: `servicebroker.sagas.started`, `transitions`, `finalized`, `concurrency_conflicts`, `stale_schedules_ignored`, `unhandled_events`, `duration` — zero `CorrelationId` metric tags)
- `SagaRuntimeLog.cs` (`[LoggerMessage]` source-generated structured logging methods for `9001`–`9010`)

### Root Primitives (`src/ServiceBroker.Net.Sagas/`) — namespace `ServiceBroker.Net.Sagas`
- `ISagaState.cs` (`Guid CorrelationId { get; set; }`, `string CurrentState { get; set; }`, `int Version { get; set; }`)
- `SagaState.cs` (`string Name`, `IEquatable<SagaState>`)
- `SagaEvent.cs` (`string Name`)
- `SagaEventOfT.cs` (`SagaEvent<TMessage> : SagaEvent`)
- `SagaSchedule.cs` (`SagaSchedule<TState, TMessage>`)
- `SagaConcurrencyMode.cs` (`Optimistic = 0`, `Pessimistic = 1`)
- `UnhandledEventBehavior.cs` (`Throw = 0`, `Ignore = 1`)
- `CompositeEventOptions.cs` (`[Flags] None = 0`, `IncludeInitial = 1`)
- `BehaviorContext.cs` (`BehaviorContext<TState>`)
- `BehaviorContextOfT.cs` (`BehaviorContext<TState, TMessage> : BehaviorContext<TState>`)
- `BehaviorExceptionContext.cs` (`BehaviorExceptionContext<TState, TMessage, TException>`)
- `ServiceBrokerStateMachine.cs` (`Initial`, `Final`, `InstanceState`, `State`, `Event`, `Schedule`, `CompositeEvent`, `Initially`, `During`, `DuringAny`, `When`, `Ignore`, `WhenEnter`, `WhenLeave`, `WhenEnterAny`, `WhenLeaveAny`, `Finally`, `SetCompletedWhenFinalized`, `SetCompleted`, `OnUnhandledEvent`, auto-initialization of declared `SagaState`/`SagaEvent<T>`/`SagaSchedule<TState, T>` properties, compile-once state graph)
- `SagaDefinition.cs` (`EndpointName`, `ConcurrentMessageLimit`, `PublishFaults`, `protected virtual void ConfigureSaga(IReceiveEndpointConfigurator)`)

### `Activities/` — namespace `ServiceBroker.Net.Sagas.Activities` (edges: `[Exceptions, Diagnostics]`)
- `ISagaActivity.cs` (`ISagaActivity<TState>`)
- `ISagaActivityOfT.cs` (`ISagaActivity<TState, TMessage>`)
- `IEventActivityBinder.cs`
- `EventActivityBinder.cs`
- `EventActivityBinderOfT.cs`
- `ExceptionActivityBinder.cs`
- `ISwitchActivityConfigurator.cs`
- Internal cohesive activity step nodes (one top-level type per file, `RCS1060` compliant): `Then`, `ThenAsync`, `Publish`, `PublishAsync`, `Send`, `SendAsync`, `Respond`, `RespondAsync`, `Schedule`, `Unschedule`, `TransitionTo`, `Finalize`, `If`/`IfElse`/`IfAsync`/`IfElseAsync`, `Switch`, `Catch<TException>`, DI-resolved `Activity<TActivity>()`.

### `Configuration/` — namespace `ServiceBroker.Net.Sagas.Configuration` (edges: `[Exceptions, Diagnostics, Activities]`)
- `IEventCorrelationConfigurator.cs` (`CorrelateById`, `CorrelateBy`, `CorrelateByContextId`, `SelectId`, `SetSagaFactory`, `InsertOnInitial`, `OnMissingInstance`)
- `IMissingInstanceConfigurator.cs` (`Discard`, `Fault`, `Execute`, `ExecuteAsync`)
- `ISagaScheduleConfigurator.cs` (`Delay`, `DelayProvider`, `UsePublish`, `DestinationEndpoint`, `UsePartitionKey`, `Received`)
- `ISagaRegistrationConfigurator.cs`
- Internal compiled graph model & `SagaCorrelationExpressionBuilder.cs` using closure-captured `ParameterBox<TProperty>` so EF Core translates `CorrelateBy` to parameterized SQL (`@__Value_0`) with zero `Reflection.Emit`, while caching `stateProperty.Compile()` for `InMemorySagaRepository`.

> Do not add explicit `using ServiceBroker.Net.Sagas;` inside child namespaces (`Exceptions`, `Diagnostics`, `Activities`, `Configuration`, `Persistence`, `Runtime`); rely on C# parent-namespace scoping so `ArchitectureGuardTests` confirms a strictly acyclic DAG.

---

## 3. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/Sagas/SagaDslCompilationTests.cs`** covering:
- Auto-initialization of `SagaState`, `SagaEvent<T>`, and `SagaSchedule<TState, T>` properties.
- State graph compilation, eager validation of missing `InstanceState`, missing correlation rules, duplicate event message types, missing `SetSagaFactory` when `TState` lacks a parameterless constructor, and `CompositeEvent` bit count bounds (`2..31`).
- `SagaCorrelationExpressionBuilder` produces parameterized `Expression<Func<TState, bool>>` (`ParameterBox<T>`) and cached compiled getter; rejects `Guid.Empty` and treats `null` message selector values as missing.
- `SendContext.ScheduleTokenId` seam: honored by `ConsumerOutgoingDispatch`, `BrokerEnvelopePreparer`, and `OutgoingMessageDispatcher`; `Guid.Empty` throws `ArgumentException`.
- `AddConsumer(Type, IConsumerDefinition?)` and `ConfigureConsumer(Type)` reject null/abstract/open-generic/non-consumer types.
- `IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()` discards buffered sends/publishes/schedules/responses.

---

## 4. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet restore`
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)` — subagents compile with `-m:1 -p:UseSharedCompilation=false --no-restore`).
5. `dotnet pack` into temporary directory `artifacts/pack-wave1` (delete immediately after verification) for:
   - `src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj`
   - `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`
   - `src/ServiceBroker.Net.Sagas/ServiceBroker.Net.Sagas.csproj` (pass `-p:SagasMinVerVersionOverride=1.0.0-preview.1`)
6. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
