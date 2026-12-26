# ServiceBroker.Net.EntityFrameworkCore

Provider-agnostic Entity Framework Core **transactional outbox** and **consumer inbox** integration for [**ServiceBroker.Net.Client**](../ServiceBroker.Net.Client/README.md).

## Overview & Bring-Your-Own-Driver Design

`ServiceBroker.Net.EntityFrameworkCore` eliminates the dual-write problem between your application's database and the ServiceBroker.NET broker while providing automatic at-least-once consumer deduplication—strictly inside **your application's own domain database** (never inside `ServiceBroker.Net.Service`'s `[sb]` schema, per `ADR-011` / `ADR-001`).

- **Bring Your Own DB Driver:** This package depends **only** on `Microsoft.EntityFrameworkCore.Relational`—it bundles **zero** database driver dependencies (`Microsoft.Data.SqlClient`, `Npgsql`, or `Microsoft.Data.Sqlite`). Your application supplies the EF Core provider package it already uses.
- **Pipeline Parity:** Captured messages pass through global `ISendFilter` / `IPublishFilter` pipelines, `IMessageSerializer`, `MaxMessageSizeBytes` checks, reserved `sb-*` header validation, full URN `MessageTypes` hierarchy resolution, and W3C `traceparent` / `tracestate` capture before persisting canonical v1.0 UTF-8 JSON `MessageEnvelope` bytes.
- **Retrying Execution Strategy Safe:** All explicit transactions run inside `dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`, so `EnableRetryOnFailure()` works out of the box.

## Installation

> **Upcoming NuGet package:** `ServiceBroker.Net.EntityFrameworkCore` is configured for packaging (`efcore/v*` releases) and has not yet been published to NuGet.org. Until published, add a project reference directly in your repository:

```xml
<ProjectReference Include="..\path\to\src\ServiceBroker.Net.EntityFrameworkCore\ServiceBroker.Net.EntityFrameworkCore.csproj" />
```

Once published:

```bash
dotnet add package ServiceBroker.Net.EntityFrameworkCore
```

## Model Configuration & Migrations

Call `AddServiceBrokerOutboxInboxEntities(...)` inside your domain `DbContext.OnModelCreating` and generate an EF Core migration as usual:

```csharp
using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.AddServiceBrokerOutboxInboxEntities(opt =>
        {
            opt.Schema = "messaging"; // optional; defaults to the model's default schema
            opt.OutboxTableName = "OutboxMessages";
            opt.InboxTableName = "InboxStates";
        });
    }
}
```

### Schema Summary

Timestamp columns use UTC `DateTime` (`DateTimeKind.Utc`) so EF Core translates comparisons, ordering, `ExecuteUpdateAsync`, and `ExecuteDeleteAsync` natively across SQL Server (`datetime2`), PostgreSQL (`timestamptz`), and SQLite (`TEXT` ISO-8601).

- **`OutboxMessages` (`OutboxMessage`):** Primary key `SequenceNumber` (`long`, identity/generated), `MessageId`, optional `OutboxId`, optional `InboxMessageId` / `InboxEndpointName`, `OperationKind` (`int`: `1` = `Send`, `2` = `Publish`), `EndpointName` (max `256`), `PartitionKey` (max `256`), `PrimaryMessageType` (max `512`), `MessageTypesJson`, `TraceParent` (max `128`), `TraceState` (max `1024`), `EnvelopeJsonUtf8`, `CreatedAtUtc`, `DeliveredAtUtc`, `LockId`, `LockedUntilUtc`, `AttemptCount` (default `0`), `NextAttemptAtUtc`, `LastError` (max `2048`, secret-redacted), optional `ScheduleTokenId` (`Guid?`), optional `ScheduledEnqueueTimeUtc` (`DateTime?`).
  - Indexes: `IX_OutboxMessages_Pending` on `(SequenceNumber, NextAttemptAtUtc, LockedUntilUtc)`, `IX_OutboxMessages_DeliveredAtUtc` on `(DeliveredAtUtc)`, `IX_OutboxMessages_LockId` on `(LockId)`, `IX_OutboxMessages_ScheduleTokenId` on `(ScheduleTokenId)`.
  - *Migration note:* Existing applications adopting message scheduling should add an EF Core migration for the nullable `ScheduleTokenId` and `ScheduledEnqueueTimeUtc` columns plus `IX_OutboxMessages_ScheduleTokenId`.
- **`InboxStates` (`InboxState`):** Primary key `Id` (`long`, identity/generated), `MessageId`, `EndpointName` (max `256`), `ReceivedAtUtc`, `ProcessedAtUtc`, `LockId`, `ConcurrencyToken`.
  - Indexes: **UNIQUE** `IX_InboxStates_MessageId_EndpointName` on `(MessageId, EndpointName)`, and `IX_InboxStates_ProcessedAtUtc` on `(ProcessedAtUtc)`.

### Customizing `OutboxModelOptions` & Filtered Indexes

`EnableFilteredIndexes` defaults to `true` using ANSI double-quoted predicates:

| Option | Default |
| :--- | :--- |
| `Schema` | `null` (model default) |
| `OutboxTableName` | `"OutboxMessages"` |
| `InboxTableName` | `"InboxStates"` |
| `EnableFilteredIndexes` | `true` |
| `PendingOutboxIndexFilter` | `"\"DeliveredAtUtc\" IS NULL"` |
| `DeliveredOutboxIndexFilter` | `"\"DeliveredAtUtc\" IS NOT NULL"` |
| `LockedOutboxIndexFilter` | `"\"LockId\" IS NOT NULL"` |
| `ProcessedInboxIndexFilter` | `"\"ProcessedAtUtc\" IS NOT NULL"` |

- **MySQL / providers without filtered indexes:** Set `opt.EnableFilteredIndexes = false`.
- **Custom naming conventions (e.g., `snake_case`) or unquoted identifiers:** Override the `*IndexFilter` strings to match your mapped column names.

## Fluent DI Quickstart

```csharp
using ServiceBroker.Net.Client;
using ServiceBroker.Net.EntityFrameworkCore;

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt =>
    {
        opt.ServiceAddress = new Uri("http://localhost:5001");
        opt.ApplicationName = "orders-service";
    });

    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o =>
    {
        // Replaces scoped IPublishEndpoint & ISendEndpointProvider with outbox decorators.
        // Singleton IBus always bypasses the Bus Outbox and sends directly to the broker.
        o.UseBusOutbox();

        // Optional: explicitly select a lock strategy (AutoDetect is the default).
        o.UseSqlServer();

        // Optional retention & polling tuning (values below show defaults):
        o.QueryDelay = TimeSpan.FromSeconds(1);
        o.QueryMessageLimit = 100;
        o.LockDuration = TimeSpan.FromSeconds(30);
        o.DuplicateDetectionWindow = TimeSpan.FromDays(3);
        o.OutboxRetentionWindow = TimeSpan.FromDays(7); // set null to disable outbox purging
        o.InboxCleanupInterval = TimeSpan.FromHours(1);
        o.CleanupBatchSize = 1_000;
    });

    // Per-endpoint consumer inbox:
    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConfigureConsumer<OrderCommandConsumer>();
        ep.UseEntityFrameworkInbox<OrdersDbContext>();
    });

    // Alternatively, apply globally across ALL receive endpoints:
    // cfg.UseEntityFrameworkInbox<OrdersDbContext>();
});
```

With `UseBusOutbox()` enabled, inject scoped `IPublishEndpoint` or `ISendEndpointProvider` alongside your `OrdersDbContext` and call `SaveChangesAsync()` once to commit both domain entities and `OutboxMessages` atomically. If `SaveChangesAsync()` is not called or throws, zero messages reach the broker. Inject singleton `IBus` whenever you intentionally want to bypass the outbox and transmit directly.

> **Multi-`DbContext` validation:** Registering `AddEntityFrameworkOutbox<TDbContext>()` twice for the same `TDbContext` or calling `UseBusOutbox()` on more than one `DbContext` throws `ServiceBrokerConfigurationException` during startup.

## Transactional Message Scheduling & Cancellation

Message scheduling is a first-class capability across both the Bus Outbox and the Consumer Inbox:

- **Bus Outbox (`UseBusOutbox()`):** Registers scoped `IMessageScheduler` as `OutboxMessageScheduler<TDbContext>`. Calls to `ScheduleSendAsync` / `SchedulePublishAsync` (and future `SendContext.ScheduledEnqueueTime` on scoped `IPublishEndpoint` / `ISendEndpointProvider`) stage `OutboxMessage` rows with `ScheduleTokenId` and `ScheduledEnqueueTimeUtc` that commit atomically with your domain writes in `SaveChangesAsync()`. `OutboxDeliveryService<TDbContext>` isolates scheduled rows into single-item chunks and dispatches them via `IRawBrokerTransportDispatcher.ScheduleRawAsync` to native SQL Server `BEGIN CONVERSATION TIMER`.
- **3-Stage `CancelScheduledAsync(tokenId)`:**
  1. **Unsaved:** If still staged in the active `DbContext.ChangeTracker`, `EfCoreOutboxMessageBuffer<TDbContext>.TryRemoveScheduled` detaches the entity and returns `true`.
  2. **Committed & Pending:** If already saved but not yet claimed/locked, `IOutboxStore.TryCancelScheduledAsync` atomically cancels the row in `OutboxMessages` and returns `true`.
  3. **Delivered to Broker:** Otherwise, cancellation delegates to `IBus.CancelScheduledAsync` to cancel the native broker conversation timer.
- **Consumer Inbox (`UseEntityFrameworkInbox<TDbContext>()`):** Calling `context.ScheduleSendAsync` / `context.SchedulePublishAsync` (or setting future `SendContext.ScheduledEnqueueTime`) inside a consumer captures scheduled rows into `EfCoreBrokerOutgoingSink<TDbContext>` within the exact same EF Core transaction as `InboxState` and domain mutations. Same-attempt `context.CancelScheduledAsync(handle.TokenId)` detaches the uncommitted `OutboxMessage` via `IBrokerOutgoingSink.TryRemoveScheduled(tokenId)` without sending an RPC.

## Zero Double-Send vs `DeliveryAck`

When a consumer executes inside `UseEntityFrameworkInbox<TDbContext>()`:

- **Downstream sends, publishes & schedules (`context.*` and DI services):** Calls to `context.PublishAsync`, `context.PublishBatchAsync`, `context.ScheduleSendAsync`, `context.SchedulePublishAsync`, `context.GetSendEndpointAsync(...).SendAsync(...)`, and DI-injected `IPublishEndpoint` / `ISendEndpointProvider` / `IMessageScheduler` are written **exclusively** to `OutboxMessages` inside the consumer's database transaction (with `InboxMessageId` and `InboxEndpointName` populated).
- **`DeliveryAck` carries zero piggybacked sends/publishes/schedules:** The gRPC `DeliveryAck` frame contains **0** `downstream_sends`, **0** `downstream_publishes`, and **0** `downstream_schedules`, preventing double-sending. `OutboxDeliveryService<TDbContext>` delivers those rows once after the database transaction commits.
- **Request/Response replies (`context.RespondAsync`):** `context.RespondAsync(...)` remains buffered in `AtomicOutgoingBuffer` and sent on `DeliveryAck` so Request/Response callers receive their reply promptly. *(If a `DeliveryAck` is lost after the DB transaction commits and the request is redelivered, `InboxConsumeFilter<TDbContext>` skips re-execution and ACKs without resending the reply, avoiding duplicate side effects.)*
- **Transactions & consumer `SaveChangesAsync()`:** `InboxConsumeFilter<TDbContext>` opens a transaction (`IsolationLevel.ReadCommitted` by default) unless one is already active on the `DbContext`. Consumers may call `SaveChangesAsync()` mid-handler—if the consumer subsequently throws, the entire transaction rolls back (`InboxState`, domain mutations, and `OutboxMessage` rows together). If an outer transaction is already open, the filter participates without committing or rolling back the caller's transaction.

## Pluggable Outbox Lock Strategies

All strategies resolve schema, table, and column names dynamically from EF Core `IEntityType` metadata and delimit identifiers with `ISqlGenerationHelper.DelimitIdentifier`. Claims use a short lease (`LockId` + `LockedUntilUtc`) outside network I/O—avoiding long-held DB locks during gRPC outages.

| Configuration Method | `OutboxLockStrategyKind` | Mechanism | Best For |
| :--- | :--- | :--- | :--- |
| *(default — omit)* | `AutoDetect` | Inspects `dbContext.Database.ProviderName` (`Microsoft.EntityFrameworkCore.SqlServer` → SQL Server, `Npgsql.EntityFrameworkCore.PostgreSQL` → PostgreSQL, otherwise Generic). | Most apps |
| `o.UseSqlServer()` | `SqlServer` | Single-round-trip CTE with `UPDLOCK, READPAST, ROWLOCK` and `OUTPUT INSERTED`. | Multi-replica SQL Server deployments (zero blocking/deadlocks) |
| `o.UsePostgres()` | `Postgres` | Single-round-trip `UPDATE ... FROM (... LIMIT ... FOR UPDATE SKIP LOCKED) ... RETURNING`. | Multi-replica PostgreSQL deployments |
| `o.UseGenericPolling()` | `Generic` | Pure EF Core LINQ candidate select + conditional `ExecuteUpdateAsync` + re-query by `LockId`. | SQLite and other relational providers |
| `o.UseLockStrategy<T>()` | `Custom` | Resolves a caller-supplied non-abstract class implementing `IOutboxLockStrategy` from DI. | Custom locking/provider tuning |

## Delivery, Retry Backoff, Crash Recovery & Retention

- **Pre-serialized batching, scheduled isolation & trace linking:** `OutboxDeliveryService<TDbContext>` sorts claimed rows by `SequenceNumber ASC`. `OutboxDeliveryBatcher` isolates scheduled rows (`ScheduledEnqueueTimeUtc is not null`) into single-item chunks dispatched via `IRawBrokerTransportDispatcher.ScheduleRawAsync`, while contiguous runs of immediate rows with the same `OperationKind` (`Send` vs `Publish`) batch within `MaxBatchPayloadBytes` via `SendRawBatchAsync` / `PublishRawBatchAsync`—all without deserializing payload CLR types or re-running send/publish filters. Delivery spans link to captured `TraceParent` / `TraceState` via `ActivityLink`.
- **gRPC credentials inheritance:** Because `OutboxDeliveryService<TDbContext>` dispatches through the registered `IRawBrokerTransportDispatcher` backed by `ServiceBroker.Net.Client`'s gRPC transport, it **automatically inherits** configured gRPC credentials (`UseApiKey`, `UseBearerTokenProvider`, `UseCredentialsProvider`, and `UseClientCertificate`) with zero extra outbox configuration.
- **Exponential backoff with jitter:** On transient transport failure, failed rows increment `AttemptCount`, store a secret-redacted `LastError` (truncated to `2048` characters), release their lease, and wait `min(DeliveryRetryMaxDelay, DeliveryRetryBaseDelay * 2^clamp(attempt - 1, 0, 10)) * jitter` (where `jitter` is in `[0.85, 1.15]`, capped at `DeliveryRetryMaxDelay`). Unattempted rows in the batch have their locks released immediately.
- **Crash recovery & graceful shutdown:** If a worker crashes while holding a lease, peer replicas reclaim those rows once `LockedUntilUtc <= nowUtc` (default `LockDuration = 30s`). On `StopAsync`, undelivered claimed locks are released promptly using a bounded 2-second cleanup timeout.
- **Bounded expiration cleanup:** `InboxCleanupService<TDbContext>` sweeps every `InboxCleanupInterval` (default `1h`), deleting expired `InboxState` rows older than `DuplicateDetectionWindow` (default `3d`) and delivered `OutboxMessage` rows older than `OutboxRetentionWindow` (default `7d`; set `null` to keep delivered rows indefinitely) in bounded batches of `CleanupBatchSize` (default `1000`). Pending rows and rows within retention are preserved.
- **Configuration validation:** Option bounds are validated eagerly at registration (`QueryDelay > 0`, `QueryMessageLimit` in `[1, 10_000]`, `LockDuration > 0`, `DuplicateDetectionWindow > 0`, `OutboxRetentionWindow is null or >= 0`, `InboxCleanupInterval > 0`, `CleanupBatchSize` in `[1, 50_000]`, `DeliveryRetryBaseDelay > 0`, `DeliveryRetryMaxDelay >= DeliveryRetryBaseDelay`).

## Polymorphic Multi-Group Endpoints Note

`InboxState` deduplicates by `(MessageId, EndpointName)`. If a single receive endpoint hosts multiple consumers bound to **different** polymorphic interfaces of the same concrete message type, `MessageDispatcher` dispatches each consumer group independently. To ensure clean per-consumer deduplication with `UseEntityFrameworkInbox<TDbContext>()`, place consumers bound to different polymorphic contracts on **distinct receive endpoints**.

## Saga Persistence (`ServiceBroker.Net.Sagas`)

`ServiceBroker.Net.EntityFrameworkCore` provides `EntityFrameworkSagaRepository<TState, TDbContext>` for durable state-machine persistence with optimistic concurrency retries, provider-agnostic pessimistic row locking, and single-transaction Saga + Outbox + Inbox atomicity.

### Saga Model Mapping (`AddServiceBrokerSagaState` / `SagaClassMap`)

Map each `ISagaState` entity inside your domain `DbContext.OnModelCreating` using either `AddServiceBrokerSagaState<TState>(...)` or a subclass of `SagaClassMap<TState>`:

```csharp
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.Sagas;

// Option 1: fluent ModelBuilder helper
modelBuilder.AddServiceBrokerSagaState<OrderState>(opt =>
{
    opt.Schema = "messaging";         // optional; defaults to model default
    opt.TableName = "OrderSagas";     // defaults to typeof(TState).Name
    opt.CurrentStateMaxLength = 64;   // default: SagaModelOptions<TState>.DefaultCurrentStateMaxLength (64)
});

// Option 2: SagaClassMap<TState> for custom properties/indexes
public sealed class OrderStateMap : SagaClassMap<OrderState>
{
    protected override string? Schema => "messaging";
    protected override string? TableName => "OrderSagas";

    protected override void ConfigureEntity(EntityTypeBuilder<OrderState> builder)
    {
        builder.Property(x => x.TotalAmount).HasPrecision(18, 2);
    }
}
```

Standard mapping applied by both helpers: primary key `PK_{TableName}` on `CorrelationId` (`ValueGeneratedNever()`), required `CurrentState` (`MaxLength(64)` default), required `Version` marked `IsConcurrencyToken()`, and index `IX_{TableName}_CurrentState` on `(CurrentState)`.

### Configuring `EntityFrameworkRepository<TState, TDbContext>`

```csharp
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.Sagas;

builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => opt.ServiceAddress = new Uri("https://localhost:5001"));
    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o => o.UseBusOutbox());
    cfg.UseEntityFrameworkInbox<OrdersDbContext>();

    cfg.AddSagaStateMachine<OrderStateMachine, OrderState>()
        .EntityFrameworkRepository<OrderState, OrdersDbContext>(repo =>
        {
            repo.ConcurrencyMode = SagaConcurrencyMode.Optimistic; // or Pessimistic
            repo.MaxConcurrencyRetries = 5;                        // default: EfCoreSagaRepositoryOptions.DefaultMaxConcurrencyRetries (5)
            repo.RetryBaseDelay = TimeSpan.FromMilliseconds(25);   // default: 25ms
            repo.RetryMaxDelay = TimeSpan.FromMilliseconds(500);   // default: 500ms
            // Optional explicit lock strategy (AutoDetect is the default):
            // repo.UseSqlServer();
            // repo.UsePostgres();
            // repo.UseGenericLocking();
            // repo.UseLockStrategy<CustomSagaLockStrategy>();
        });

    cfg.ConfigureEndpoints();
});
```

### Optimistic vs Pessimistic Locking Strategies (`ISagaLockStrategy`)

All strategies resolve schema, table, and key column names dynamically from EF Core `IEntityType` metadata and `ISqlGenerationHelper.DelimitIdentifier` (zero DB-driver package dependencies):

| Method | `SagaLockStrategyKind` | Behavior |
| :--- | :--- | :--- |
| *(default — omit)* | `AutoDetect` | Inspects `dbContext.Database.ProviderName` (`Microsoft.EntityFrameworkCore.SqlServer` → SQL Server, `Npgsql.EntityFrameworkCore.PostgreSQL` → PostgreSQL, otherwise Generic). |
| `repo.UseSqlServer()` | `SqlServer` | Tracked `SELECT * FROM [schema].[Table] WITH (UPDLOCK, ROWLOCK) WHERE [CorrelationId] = @p0`. |
| `repo.UsePostgres()` | `Postgres` | Tracked `SELECT * FROM "schema"."Table" WHERE "CorrelationId" = @p0 FOR UPDATE`. |
| `repo.UseGenericLocking()` | `Generic` | EF Core LINQ lookup backed by optimistic `Version` concurrency (SQLite/other providers). |
| `repo.UseLockStrategy<T>()` | `Custom` | Resolves a caller-supplied non-abstract `ISagaLockStrategy` implementation from DI. |

### Single-Transaction Saga + Outbox + Inbox Atomicity

- **Repository-owned transaction:** When no transaction is open on `TDbContext`, `EntityFrameworkSagaRepository` runs inside `dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`. On `DbUpdateConcurrencyException` or initial-insert PK races, it rolls back, calls `ChangeTracker.Clear()`, clears buffered outgoing sends/publishes/schedules via `IBrokerConsumeOutgoingScope.ClearBufferedOutgoing()`, waits jittered backoff via `TimeProvider`, and retries cleanly.
- **Inbox-owned transaction (`UseEntityFrameworkInbox<TDbContext>()`):** When `dbContext.Database.CurrentTransaction != null`, `EntityFrameworkSagaRepository` joins `InboxConsumeFilter`'s transaction without nesting `CreateExecutionStrategy()` or `BeginTransactionAsync()`. `InboxState`, `TState`, domain entities, and `OutboxMessage` rows (including scheduled timeouts) commit in **one** SQL transaction. On conflict, throwing `SagaConcurrencyException` causes `InboxConsumeFilter` to roll back the entire transaction, clear `ChangeTracker`, clear buffered outgoing messages, and retry safely under `EnableRetryOnFailure()`.

## Testing with `ITestHarness`, SQLite & `TimeProvider`

`ServiceBroker.Net.Testing`'s `ITestHarness` automatically discovers, starts, and stops `OutboxDeliveryService<TDbContext>` and `InboxCleanupService<TDbContext>` via `IServiceBrokerHostedService`—even in bare `ServiceCollection` unit tests without a full `IHost`:

```csharp
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Testing;

await using var connection = new SqliteConnection("Data Source=:memory:");
await connection.OpenAsync();

var services = new ServiceCollection();
services.AddDbContext<OrdersDbContext>(opt => opt.UseSqlite(connection));

services.AddServiceBrokerTestHarness(cfg =>
{
    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o =>
    {
        o.UseBusOutbox();
        o.UseGenericPolling();
        o.QueryDelay = TimeSpan.FromMilliseconds(50);
    });

    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.ConfigureConsumer<OrderCommandConsumer>();
        ep.UseEntityFrameworkInbox<OrdersDbContext>();
    });
});

await using ServiceProvider sp = services.BuildServiceProvider();
await using (AsyncServiceScope init = sp.CreateAsyncScope())
{
    OrdersDbContext db = init.ServiceProvider.GetRequiredService<OrdersDbContext>();
    await db.Database.EnsureCreatedAsync();
}

ITestHarness harness = sp.GetRequiredService<ITestHarness>();
await harness.StartAsync();

await using (AsyncServiceScope scope = sp.CreateAsyncScope())
{
    OrdersDbContext db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
    IPublishEndpoint publisher = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

    db.Orders.Add(new Order { Id = "ord-1", Total = 49.95m });
    await publisher.PublishAsync(new OrderSubmitted("ord-1", 49.95m, DateTimeOffset.UtcNow));
    await db.SaveChangesAsync(); // Commits order + OutboxMessage atomically
}

Assert.IsTrue(await harness.Published.AnyAsync<OrderSubmitted>(e => e.OrderId == "ord-1"));
Assert.IsTrue(await harness.Consumed.AnyAsync<OrderSubmitted>(e => e.OrderId == "ord-1"));
```

Inject a custom `TimeProvider` singleton (or set `TestHarnessOptions.TimeProvider`) to control polling delays, retry backoff, lease expiration, and cleanup sweeps deterministically without real sleeps.

## Documentation & Resources

- **Sagas Package (upcoming NuGet):** [`ServiceBroker.Net.Sagas`](../ServiceBroker.Net.Sagas/README.md)
- **Outbox Abstractions Package:** [`ServiceBroker.Net.Outbox.Abstractions`](../ServiceBroker.Net.Outbox.Abstractions/README.md)
- **Client SDK Package:** [`ServiceBroker.Net.Client`](../ServiceBroker.Net.Client/README.md)
- **Testing Harness Package:** [`ServiceBroker.Net.Testing`](../ServiceBroker.Net.Testing/README.md)
- **Abstractions Package:** [`ServiceBroker.Net.Abstractions`](../ServiceBroker.Net.Abstractions/README.md)
- **Repository Root & Quickstart:** [`ServiceBroker.NET`](../../README.md)
- **Feature Specification:** [`docs/fullfeature/02-transactional-outbox-and-inbox.md`](../../docs/fullfeature/02-transactional-outbox-and-inbox.md)
- **Architecture & ADRs:** [`docs/spec`](../../docs/spec/README.md)
- **License:** [MIT](../../LICENSE)
