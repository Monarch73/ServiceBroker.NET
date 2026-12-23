# Wave 2 — `ServiceBroker.Net.EntityFrameworkCore` Scaffold, Entities, Model Config, Lock Strategies & Stores

## Goal

Create the provider-agnostic packable `ServiceBroker.Net.EntityFrameworkCore` library (depending only on `Microsoft.EntityFrameworkCore.Relational` — zero DB-driver dependencies), define the `OutboxMessage` and `InboxState` entities and `ModelBuilder` configuration, implement pluggable `IOutboxLockStrategy` providers, and implement `EfCoreOutboxStore<TDbContext>` and `EfCoreInboxStore<TDbContext>`.

---

## Package, Solution & Project Changes

1. **`Directory.Packages.props` (edit):**
   - Add centralized EF Core `10.0.x` versions (target `10.0.16`, or latest published `10.0.x` matching restore; if `CentralPackageTransitivePinningEnabled` reports a transitive version bump on `Microsoft.Extensions.*` from `10.0.15` to `10.0.16`, align those matching `PackageVersion` entries in the same edit):
     - `Microsoft.EntityFrameworkCore`
     - `Microsoft.EntityFrameworkCore.Relational`
     - `Microsoft.EntityFrameworkCore.Sqlite` (test-only)
     - `Microsoft.EntityFrameworkCore.SqlServer` (test-only)
2. **`src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj` (new):**
   - `<RootNamespace>ServiceBroker.Net.EntityFrameworkCore</RootNamespace>`
   - `<PackageId>ServiceBroker.Net.EntityFrameworkCore</PackageId>`
   - `<Description>EF Core transactional outbox and consumer inbox integration for ServiceBroker.Net.Client (provider-agnostic Relational package supporting SQL Server, PostgreSQL, SQLite, and generic polling).</Description>`
   - `<IsPackable>true</IsPackable>`
   - `<EnablePackageValidation>true</EnablePackageValidation>`
   - `<GenerateDocumentationFile>true</GenerateDocumentationFile>`
   - `<PackageReadmeFile>README.md</PackageReadmeFile>`
   - `<MinVerTagPrefix>outbox/v</MinVerTagPrefix>`
   - `<None Include="README.md" Pack="true" PackagePath="\" />`
   - ProjectReferences:
     - `..\ServiceBroker.Net.Abstractions\ServiceBroker.Net.Abstractions.csproj`
     - `..\ServiceBroker.Net.Outbox.Abstractions\ServiceBroker.Net.Outbox.Abstractions.csproj`
     - `..\ServiceBroker.Net.Client\ServiceBroker.Net.Client.csproj`
   - PackageReferences (all centrally versioned — **zero** `SqlClient`, `Npgsql`, or `Sqlite`):
     - `Microsoft.EntityFrameworkCore.Relational`
     - `Microsoft.Extensions.Hosting.Abstractions`
     - `Microsoft.Extensions.Logging.Abstractions`
     - `Microsoft.Extensions.Options`
     - `MinVer` (`PrivateAssets="All"`)
   - `<InternalsVisibleTo Include="ServiceBroker.Net.Tests" />`
3. Initial `src/ServiceBroker.Net.EntityFrameworkCore/README.md` (expanded fully in Wave 4).
4. **`ServiceBroker.Net.slnx` (edit):**
   - Add `<Project Path="src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj" />`.
5. **`src/ServiceBroker.Net.Tests/ServiceBroker.Net.Tests.csproj` (edit):**
   - Add `<ProjectReference Include="..\ServiceBroker.Net.EntityFrameworkCore\ServiceBroker.Net.EntityFrameworkCore.csproj" />`.
   - Add test-only `<PackageReference Include="Microsoft.EntityFrameworkCore.Sqlite" />` and `<PackageReference Include="Microsoft.EntityFrameworkCore.SqlServer" />`.

---

## Source Files to Create (1 top-level type per file, file-scoped namespace)

Respect the layered DAG (`Entities -> {Configuration, Locking} -> Stores -> Runtime -> Root`).

### `Entities/` (`ServiceBroker.Net.EntityFrameworkCore.Entities`)
- `OutboxMessage.cs` — mutable EF entity with all 20 columns from `README.md` §4 (`DateTime` UTC properties suffixed `*Utc`).
- `InboxState.cs` — mutable EF entity with all 7 columns (`Id`, `MessageId`, `EndpointName`, `ReceivedAtUtc`, `ProcessedAtUtc`, `LockId`, `ConcurrencyToken`).

### `Configuration/` (`ServiceBroker.Net.EntityFrameworkCore.Configuration`)
- `OutboxModelOptions.cs` — `Schema`, `OutboxTableName` (`"OutboxMessages"`), `InboxTableName` (`"InboxStates"`), `EnableFilteredIndexes` (`true`), `PendingOutboxIndexFilter`, `DeliveredOutboxIndexFilter`, `LockedOutboxIndexFilter`, `ProcessedInboxIndexFilter`.
- `OutboxMessageEntityTypeConfiguration.cs` — `IEntityTypeConfiguration<OutboxMessage>` configuring table/schema, PK, column lengths, `OperationKind` `int` conversion, default `0` for `AttemptCount`, and ANSI-quoted filtered indexes when `EnableFilteredIndexes == true`.
- `InboxStateEntityTypeConfiguration.cs` — `IEntityTypeConfiguration<InboxState>` configuring table/schema, PK, `EndpointName` max length `256`, `ConcurrencyToken` (`IsConcurrencyToken()`), unique index `IX_InboxStates_MessageId_EndpointName`, and filtered index `IX_InboxStates_ProcessedAtUtc`.
- `OutboxModelBuilderExtensions.cs` — `public static ModelBuilder AddServiceBrokerOutboxInboxEntities(this ModelBuilder modelBuilder, Action<OutboxModelOptions>? configure = null)`.
- `EfCoreOutboxOptions.cs` — concrete options extending/composing `OutboxOptions` with `IsolationLevel` (default `ReadCommitted`), `UseBusOutbox`, and selected lock strategy descriptor.
- `EfCoreOutboxOptionsOfT.cs` — typed wrapper `EfCoreOutboxOptions<TDbContext>` enabling multiple independent `DbContext` registrations in the same DI container.
- `IEntityFrameworkOutboxConfigurator.cs` — public fluent interface (`QueryDelay`, `QueryMessageLimit`, `LockDuration`, `DuplicateDetectionWindow`, `OutboxRetentionWindow`, `InboxCleanupInterval`, `CleanupBatchSize`, `DeliveryRetryBaseDelay`, `DeliveryRetryMaxDelay`, `IsolationLevel`, `DisableDeliveryService`, `DisableInboxCleanupService`, `UseBusOutbox()`, `UseSqlServer()`, `UsePostgres()`, `UseGenericPolling()`, `UseLockStrategy<TStrategy>()`).
- `EntityFrameworkOutboxConfigurator.cs` — internal implementation with eager fail-fast validation (`ServiceBrokerConfigurationException`).

### `Locking/` (`ServiceBroker.Net.EntityFrameworkCore.Locking`)
- `IOutboxLockStrategy.cs` — `Task<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(DbContext dbContext, Guid lockId, int limit, DateTime nowUtc, DateTime lockedUntilUtc, CancellationToken cancellationToken = default)`.
- `EfCoreRelationalMetadataHelper.cs` — resolves table name, schema, and mapped column names for `OutboxMessage` / `InboxState` from `dbContext.Model.FindEntityType(...)` and quotes every identifier via `ISqlGenerationHelper.DelimitIdentifier(...)`. Exposes `EnsureModelConfigured<TDbContext>(DbContext dbContext)` checking both entities exist in-memory (no DB connection opened).
- `EfCoreUniqueConstraintDetector.cs` — provider-agnostic `IsUniqueConstraintViolation(DbUpdateException ex)`:
  - `DbException.SqlState == "23505"` (PostgreSQL)
  - Reflection-cached `Number` property: `2601` or `2627` (SQL Server), `1062` (MySQL)
  - Reflection-cached `SqliteExtendedErrorCode is 1555 or 2067` or `SqliteErrorCode == 19` (SQLite)
- `SqlServerOutboxLockStrategy.cs` — internal `BuildClaimSql(DbContext dbContext)` (for unit testing) + execution using single-round-trip CTE with `WITH (UPDLOCK, READPAST, ROWLOCK)` and `OUTPUT INSERTED.<all 20 columns>`, parameterized (`@limit`, `@now`, `@lockId`, `@lockedUntil`), explicitly managing `DbConnection` open/close only if it opened the connection and attaching `dbContext.Database.CurrentTransaction?.GetDbTransaction()`. Sorts returned rows by `SequenceNumber ASC`.
- `PostgresOutboxLockStrategy.cs` — internal `BuildClaimSql(DbContext dbContext)` + single-round-trip `UPDATE ... FROM (... LIMIT @limit FOR UPDATE SKIP LOCKED) ... RETURNING o.<all 20 columns>`, parameterized and transaction-aware. Sorts returned rows by `SequenceNumber ASC`.
- `GenericOutboxLockStrategy.cs` — pure EF Core LINQ: select up to `limit` pending `SequenceNumber`s (`AsNoTracking`), conditional `ExecuteUpdateAsync` matching `DeliveredAtUtc == null && (NextAttemptAtUtc == null || NextAttemptAtUtc <= nowUtc) && (LockedUntilUtc == null || LockedUntilUtc <= nowUtc)`, re-query `.AsNoTracking().Where(m => m.LockId == lockId && m.DeliveredAtUtc == null).OrderBy(m => m.SequenceNumber)`.
- `AutoDetectOutboxLockStrategy.cs` — delegates based on `dbContext.Database.ProviderName`:
  - `Microsoft.EntityFrameworkCore.SqlServer` -> `SqlServerOutboxLockStrategy`
  - `Npgsql.EntityFrameworkCore.PostgreSQL` -> `PostgresOutboxLockStrategy`
  - Otherwise -> `GenericOutboxLockStrategy`

### `Stores/` (`ServiceBroker.Net.EntityFrameworkCore.Stores`)
- `OutboxEntityMapper.cs` — maps `OutboxMessage` <-> `OutboxMessageRecord` and `InboxState` <-> `InboxStateRecord`, enforcing `DateTime.SpecifyKind(..., DateTimeKind.Utc)` and `DateTimeOffset` offset `TimeSpan.Zero`, plus JSON serialization/deserialization of `MessageTypesJson`.
- `EfCoreOutboxStore.cs` (`EfCoreOutboxStore<TDbContext> : IOutboxStore`) — executes all claims/updates/deletes through `dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`:
  - `ClaimBatchAsync`: delegates to lock strategy holder.
  - `MarkDeliveredAsync`: `ExecuteUpdateAsync` filtering `SequenceNumber` in list AND `LockId == lockId && DeliveredAtUtc == null`.
  - `RecordDeliveryFailureAsync`: `ExecuteUpdateAsync` filtering `SequenceNumber` in list AND `LockId == lockId && DeliveredAtUtc == null`, incrementing `AttemptCount + 1`, clearing `LockId` & `LockedUntilUtc`, setting `NextAttemptAtUtc` and scrubbed/truncated `LastError`.
  - `ReleaseLockAsync`: `ExecuteUpdateAsync` filtering `SequenceNumber` in list AND `LockId == lockId && DeliveredAtUtc == null`, clearing `LockId` & `LockedUntilUtc` (does **not** touch `AttemptCount`).
  - `PurgeDeliveredAsync`: selects up to `batchSize` oldest `SequenceNumber`s where `DeliveredAtUtc != null && DeliveredAtUtc <= olderThanUtc`, then `ExecuteDeleteAsync` on those IDs.
- `EfCoreInboxStore.cs` (`EfCoreInboxStore<TDbContext> : IInboxStore`):
  - `FindAsync`: `AsNoTracking()` lookup by `(MessageId, EndpointName)`.
  - `PurgeExpiredAsync`: selects up to `batchSize` oldest `Id`s where `ProcessedAtUtc != null && ProcessedAtUtc <= olderThanUtc`, then `ExecuteDeleteAsync` on those IDs.

---

## Wave 2 Unit Tests (1 top-level type per file under `src/ServiceBroker.Net.Tests/Unit/Outbox/`)

- Test fixture types (separate `.cs` files respecting `RCS1060`): `OutboxTestDbContext.cs`, `TestOrderEntity.cs`, `EfCoreModelAndLockStrategyTests.cs`.
- Verify:
  - `AddServiceBrokerOutboxInboxEntities` defaults, custom schema/table names, `EnableFilteredIndexes = false`, and custom filter overrides.
  - `SqlServerOutboxLockStrategy.BuildClaimSql` and `PostgresOutboxLockStrategy.BuildClaimSql` emit properly delimited schema/table/column names, `UPDLOCK, READPAST, ROWLOCK`, and `FOR UPDATE SKIP LOCKED` with zero unparameterized values.
  - `EfCoreUniqueConstraintDetector` recognizes SQL Server (`2601`/`2627`), PostgreSQL (`23505`), SQLite (`1555`/`2067`/code `19`), MySQL (`1062`), and rejects unrelated errors.
  - `GenericOutboxLockStrategy` on SQLite (file or shared-cache in-memory connection) claims disjoint batches concurrently, honors `NextAttemptAtUtc` and `LockedUntilUtc`, and preserves `SequenceNumber` order.
  - `EfCoreOutboxStore` mark-delivered, record-failure (increments `AttemptCount`, scrubs secret), release-lock (preserves `AttemptCount`), and bounded `PurgeDeliveredAsync` / `PurgeExpiredAsync`.

---

## Wave 2 Gate

Run sequentially:
1. `dotnet --version` (confirm `10.x`)
2. `dotnet restore`
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
5. `dotnet test --no-build --filter TestCategory=Unit`
