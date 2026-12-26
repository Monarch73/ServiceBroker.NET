# Wave 3 — EF Core Saga Repository, Locking Strategies & Outbox/Inbox Atomicity

## Goal

Add `EntityFrameworkSagaRepository<TState, TDbContext>` inside `ServiceBroker.Net.EntityFrameworkCore` with provider-agnostic pessimistic locking (`ISagaLockStrategy`), optimistic concurrency retries with bounded jitter, EF Core model configuration helpers, and single-transaction atomicity with Feature #02 `InboxConsumeFilter<TDbContext>`, `OutboxMessages`, `OutboxMessageScheduler<TDbContext>`, and `SqlServerRetryingExecutionStrategy`.

---

## 1. Modified Files in `src/ServiceBroker.Net.EntityFrameworkCore/` (2)

1. **`src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj`**
   - Add `<ProjectReference Include="..\ServiceBroker.Net.Sagas\ServiceBroker.Net.Sagas.csproj" />`.
   - Zero DB-driver packages (`Microsoft.Data.SqlClient`, `Npgsql`, `Microsoft.Data.Sqlite`) added.
2. **`src/ServiceBroker.Net.EntityFrameworkCore/Runtime/InboxConsumeFilter.cs`**
   - Wrap the `CreateExecutionStrategy().ExecuteAsync(...)` invocation in a bounded `SagaConcurrencyException` retry loop (active **only** when `_dbContext.Database.CurrentTransaction is null`, preserving caller-owned outer transactions):
     - On `SagaConcurrencyException`, wait the jittered delay computed via `_timeProvider` (respecting `MaxConcurrencyRetries`, `RetryBaseDelay`, `RetryMaxDelay`), call `_dbContext.ChangeTracker.Clear()`, call `_outgoingScope.ClearBufferedOutgoing()`, and retry cleanly.
     - Re-throw `SagaConcurrencyException` once attempts are exhausted.

---

## 2. New Files in `src/ServiceBroker.Net.EntityFrameworkCore/` (15)

> Keep **zero** new namespaces and **zero** DAG edge changes in `ServiceBroker.Net.EntityFrameworkCore` (`Entities -> []`, `Configuration -> [Entities]`, `Locking -> [Entities]`, `Stores -> [Entities, Configuration, Locking]`, `Runtime -> [Entities, Configuration, Locking, Stores]`, root -> `[Configuration, Locking, Stores, Runtime]`).

### `Configuration/` (8)
1. `SagaModelOptions.cs` — `TableName`, `Schema`, `CurrentStateMaxLength = 64`.
2. `SagaModelBuilderExtensions.cs` — `modelBuilder.AddServiceBrokerSagaState<TState>(Action<SagaModelOptions<TState>>? configure = null)`.
3. `SagaStateEntityTypeConfiguration.cs` — configures PK `CorrelationId` (`ValueGeneratedNever()`), required `CurrentState` (`MaxLength`), required `Version` (`IsConcurrencyToken()`), and index `IX_{TableName}_CurrentState`.
4. `SagaClassMap.cs` — abstract `SagaClassMap<TState> : IEntityTypeConfiguration<TState>` base class applying standard saga keys/indexes/concurrency token before custom subclass mappings.
5. `SagaLockStrategyKind.cs` — `AutoDetect = 0`, `SqlServer = 1`, `Postgres = 2`, `Generic = 3`.
6. `EfCoreSagaRepositoryOptions.cs` — `ConcurrencyMode = Optimistic`, `LockStrategyKind = AutoDetect`, `IsolationLevel = ReadCommitted`, `MaxConcurrencyRetries = 5`, `RetryBaseDelay = 25ms`, `RetryMaxDelay = 500ms`.
7. `IEfCoreSagaRepositoryConfigurator.cs` — fluent configurator (`ConcurrencyMode`, `UseSqlServer()`, `UsePostgres()`, `UseGenericLocking()`, `UseLockStrategy<TStrategy>()`, `IsolationLevel`, `MaxConcurrencyRetries`, `RetryBaseDelay`, `RetryMaxDelay`).
8. `EfCoreSagaRepositoryConfigurator.cs` — concrete implementation with eager bounds validation.

### `Locking/` (6)
1. `ISagaLockStrategy.cs` — `Task<TState?> LoadForUpdateAsync<TState>(DbContext dbContext, Guid correlationId, CancellationToken cancellationToken) where TState : class, ISagaState;`.
2. `EfCoreSagaMetadataHelper.cs` — resolves table, schema, and `CorrelationId` column names from EF Core `IEntityType` delimited via `ISqlGenerationHelper.DelimitIdentifier` (zero hardcoded identifiers, zero SQL injection risk, zero DB-driver dependencies).
3. `SqlServerSagaLockStrategy.cs` — tracked `FromSqlRaw`: `SELECT * FROM [schema].[Table] WITH (UPDLOCK, ROWLOCK) WHERE [CorrelationId] = @p0`.
4. `PostgresSagaLockStrategy.cs` — tracked `FromSqlRaw`: `SELECT * FROM "schema"."Table" WHERE "CorrelationId" = @p0 FOR UPDATE`.
5. `GenericSagaLockStrategy.cs` — EF Core LINQ lookup relying on optimistic `Version` concurrency token (for SQLite and other relational providers).
6. `AutoDetectSagaLockStrategy.cs` — selects `SqlServer`, `Postgres`, or `Generic` by inspecting `dbContext.Database.ProviderName`.

### `Stores/` (2)
1. `SagaLockStrategyRegistration.cs` — singleton holder binding `TState` + `TDbContext` to its resolved stateless `ISagaLockStrategy`.
2. `EntityFrameworkSagaRepository.cs` — scoped implementation of `ISagaRepository<TState>` and `ISagaQueryRepository<TState>`:
   - Validates in-memory that `TState` is mapped in `_dbContext.Model` (throws actionable `ServiceBrokerConfigurationException` if missing).
   - **When `CurrentTransaction != null` (`InboxConsumeFilter` or caller-owned tx):** participates directly without nesting `CreateExecutionStrategy()` or `BeginTransactionAsync()`. On `DbUpdateConcurrencyException` or initial-insert PK unique violation (`EfCoreUniqueConstraintDetector`), throws `SagaConcurrencyException` carrying retry policy options.
   - **When `CurrentTransaction == null`:** executes bounded optimistic retry loop inside `CreateExecutionStrategy().ExecuteAsync(...)`, owning begin/commit/rollback, clearing `ChangeTracker` and calling `_outgoingScope.ClearBufferedOutgoing()` on conflict with `TimeProvider`-based jitter.
   - **Under `ConcurrencyMode.Pessimistic`:** loads via `ISagaLockStrategy` (for `CorrelateBy`, queries matching `CorrelationId` via SQL expression, locks row via `ISagaLockStrategy`, and re-verifies the compiled predicate on the locked entity).
   - Increments `Version` on every persisted mutation; skips initial `INSERT` when an initial event transitions straight to `Final` with `SetCompletedWhenFinalized()`.

### Root (1)
1. `EntityFrameworkSagaConfiguratorExtensions.cs` — `EntityFrameworkRepository<TState, TDbContext>(this ISagaRegistrationConfigurator<TState> cfg, Action<IEfCoreSagaRepositoryConfigurator>? configure = null)`.

---

## 3. Unit / Component Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/Sagas/EntityFrameworkSagaRepositoryTests.cs`** (using SQLite + `ITestHarness`) covering:
- `SqlServerSagaLockStrategy` and `PostgresSagaLockStrategy` generate properly delimited `WITH (UPDLOCK, ROWLOCK)` / `FOR UPDATE` SQL with custom schema/table names.
- `CorrelateBy` produces parameterized SQL (`@__Value_0`) and returns matching rows accurately (ignoring `null` selectors).
- Missing `TState` model configuration throws actionable `ServiceBrokerConfigurationException`.
- `Optimistic` retry handles `DbUpdateConcurrencyException` and PK insert races cleanly with zero duplicate outgoing messages.
- `SetCompletedWhenFinalized()` deletes finalized rows from the database (and skips inserting on initial-to-final).
- Atomic Saga + `OutboxMessage` + `InboxState` commit on success and full rollback on consumer exception.
- `InboxConsumeFilter` retries cleanly on `SagaConcurrencyException` with `ChangeTracker.Clear()` and `ClearBufferedOutgoing()`.
- `SagaClassMap<TState>` and `modelBuilder.AddServiceBrokerSagaState<TState>()` configure keys, `MaxLength`, `Version` concurrency token, and index identically.

---

## 4. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet restore`
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
5. `dotnet pack src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj --no-build -p:OutboxMinVerVersionOverride=1.0.0-preview.1 -o artifacts/pack-wave3` (delete immediately after verification).
6. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
