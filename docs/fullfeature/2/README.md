# Feature 02 Specification & Execution Plan: Transactional Outbox & Consumer Inbox

- **Status:** Draft (Ready for Approval & Implementation)
- **Source Specification:** [`docs/fullfeature/02-transactional-outbox-and-inbox.md`](../02-transactional-outbox-and-inbox.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Line Endings & Style:** UTF-8 without BOM, LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` types and members (`GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `<EnablePackageValidation>true</EnablePackageValidation>`).

---

## 1. Goal & Scope

Eliminate the dual-write problem left open by `ADR-011` and provide automatic at-least-once consumer deduplication strictly inside the **client application's own domain database** (never inside `ServiceBroker.Net.Service`'s `[sb]` schema, per `ADR-011` / `ADR-001`).

### In Scope
- New packable NuGet **`ServiceBroker.Net.Outbox.Abstractions`** containing provider-agnostic outbox/inbox contracts, records, options, exception, and OpenTelemetry metrics (zero EF Core, SQL, gRPC, or Client dependencies).
- Minimal additive, binary-compatible extensibility seams in **`ServiceBroker.Net.Client`** (`IServiceBrokerClientServiceConfigurator`, `IServiceBrokerHostedService`, `ServiceBroker.Net.Client.Extensibility.*`).
- Minimal hosted-service startup hook in **`ServiceBroker.Net.Testing`** so `ITestHarness` automatically manages `IServiceBrokerHostedService` instances (outbox delivery + inbox cleanup) in bare `ServiceCollection` tests.
- New packable NuGet **`ServiceBroker.Net.EntityFrameworkCore`** (depending only on `Microsoft.EntityFrameworkCore.Relational`, zero DB-driver dependencies):
  - `OutboxMessage` and `InboxState` entities and `ModelBuilder.AddServiceBrokerOutboxInboxEntities(...)`.
  - Pluggable `IOutboxLockStrategy`: SQL Server (`UPDLOCK, READPAST, ROWLOCK` CTE), PostgreSQL (`FOR UPDATE SKIP LOCKED`), Generic/SQLite (`ExecuteUpdateAsync`), plus provider auto-detection and custom strategy hook.
  - Scoped Bus Outbox decorators (`OutboxPublishEndpoint<TDbContext>`, `OutboxSendEndpointProvider<TDbContext>`, `OutboxSendEndpoint<TDbContext>`) enabled via `UseBusOutbox()`.
  - Consumer Inbox filter (`InboxConsumeFilter<TDbContext>`) enabled via `ep.UseEntityFrameworkInbox<TDbContext>()` or global `cfg.UseEntityFrameworkInbox<TDbContext>()`.
  - Background `OutboxDeliveryService<TDbContext>` (multi-replica safe, contiguous-run batching, exponential backoff with jitter, W3C span linking, graceful shutdown lock release) and `InboxCleanupService<TDbContext>` (bounded-batch purging).
- Unit/component tests (SQLite + `ITestHarness` + virtual `TimeProvider`), real SQL Server Testcontainers integration tests, architecture guard tests, XML docs, and package `README.md` files.

### Out of Scope
- Non-EF Core storage providers (Dapper, Marten, MongoDB, raw ADO.NET) — enabled by `ServiceBroker.Net.Outbox.Abstractions` for future packages.
- Storing outbox/inbox tables inside `ServiceBroker.Net.Service`'s `[sb]` schema (`ADR-011` / `ADR-001`).
- Any change to `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Service`, `protos/servicebroker/v1/broker.proto`, or the canonical v1.0 `MessageEnvelope` wire format.
- Saga / state-machine persistence (`Feature #07` builds on top of `ServiceBroker.Net.EntityFrameworkCore`).
- Exactly-once *broker delivery* without a consumer inbox (outbox delivery is at-least-once; the consumer inbox guarantees idempotent exactly-once processing).
- Optional EF Core `SaveChangesInterceptor` to wake `OutboxDeliveryService<TDbContext>` immediately on Bus Outbox `SaveChangesAsync` (can be added additively later; `InboxConsumeFilter` already signals immediately).

---

## 2. Acceptance Criteria (`AC-1` – `AC-14`)

1. **AC-1 (Bus Outbox Atomicity & Rollback):** Given `cfg.AddEntityFrameworkOutbox<TDbContext>(o => o.UseBusOutbox())`, when application code saves a domain entity and calls scoped `IPublishEndpoint.PublishAsync` or `ISendEndpointProvider.GetSendEndpointAsync(...).SendAsync(...)` without committing (or when `SaveChangesAsync` throws/rolls back), then zero `OutboxMessage` rows are committed and zero messages reach the broker. When `SaveChangesAsync` succeeds, both the domain entity and `OutboxMessage` rows commit atomically and `OutboxDeliveryService<TDbContext>` delivers them to the broker.
2. **AC-2 (`IBus` Bypasses Bus Outbox):** Given `UseBusOutbox()` is enabled, when code injects singleton `IBus` and calls `PublishAsync` or `GetSendEndpointAsync`, then messages are transmitted directly to the broker transport without writing to `OutboxMessages`.
3. **AC-3 (Pipeline Parity on Outbox Capture):** Given registered global `ISendFilter` / `IPublishFilter`, custom `IMessageSerializer` or `ConfigureJsonOptions`, polymorphic message contracts, `PartitionKey`, `CorrelationId`, `CausationId`, `TimeToLive`, custom headers, and an active `Activity`, when a message is captured via Bus Outbox or Consumer Inbox, then all filters execute in FIFO order, reserved `sb-*` headers are rejected, `MaxMessageSizeBytes` is enforced, the full URN `MessageTypes` hierarchy and W3C `traceparent`/`tracestate` are persisted in `EnvelopeJsonUtf8`, and filter short-circuiting prevents persisting the row.
4. **AC-4 (Consumer Inbox Deduplication):** Given an endpoint configured with `ep.UseEntityFrameworkInbox<TDbContext>()`, when `(MessageId, EndpointName)` is processed successfully and redelivered within `DuplicateDetectionWindow`, then the consumer does **not** re-execute, zero duplicate domain mutations or outbox rows are written, the delivery is ACKed immediately, and `servicebroker.inbox.duplicates_skipped` increments. Delivering the same `MessageId` to a **different** `EndpointName` sharing the same `DbContext` executes normally once per endpoint.
5. **AC-5 (Zero Double-Send Inside Consumer Inbox + `RespondAsync` Preserved):** Given a consumer executing inside `ep.UseEntityFrameworkInbox<TDbContext>()`, when it emits downstream messages via `context.PublishAsync`, `context.PublishBatchAsync`, `context.GetSendEndpointAsync`, OR DI-injected `IPublishEndpoint`/`ISendEndpointProvider`, then all downstream sends/publishes are written exclusively to `OutboxMessages` (with `InboxMessageId` and `InboxEndpointName` set and ambient `CorrelationId`/`CausationId` propagated), `DeliveryAck` carries **0** piggybacked `downstream_sends` and **0** `downstream_publishes`, and messages are delivered once by `OutboxDeliveryService<TDbContext>`. For Request/Response messages, `context.RespondAsync(...)` remains buffered in `AtomicOutgoingBuffer` and sent on `DeliveryAck`.
6. **AC-6 (Atomic Consumer Rollback & Retry Compatibility):** Given a consumer inside `ep.UseEntityFrameworkInbox<TDbContext>()` that mutates domain entities, calls `context.PublishAsync(...)`, and throws (whether or not the consumer called `dbContext.SaveChangesAsync()` before throwing), then the DB transaction rolls back `InboxState`, domain mutations, and `OutboxMessage` rows together. Subsequent Tier 1 immediate retry or Tier 2 delayed redelivery executes cleanly and commits once it succeeds.
7. **AC-7 (Concurrent Redelivery Race Safety):** Given two concurrent delivery attempts for the exact same `(MessageId, EndpointName)` against SQL Server (or PostgreSQL/SQLite), unique-index enforcement on `InboxStates(MessageId, EndpointName)` guarantees the consumer commits at most once; the racing duplicate handles the unique constraint violation without faulting when `ProcessedAtUtc` is already set, and short-circuits with ACK.
8. **AC-8 (Retrying Execution Strategy Compatibility):** Given a `TDbContext` configured with `EnableRetryOnFailure()` (`SqlServerRetryingExecutionStrategy`), `InboxConsumeFilter<TDbContext>`, `OutboxDeliveryService<TDbContext>`, and `InboxCleanupService<TDbContext>` run all explicit transactions inside `dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`.
9. **AC-9 (Multi-Replica Safe Delivery & Strict Ordering):** Given multiple concurrent `OutboxDeliveryService<TDbContext>` instances targeting the same SQL Server database with `UseSqlServer()`, each pending `OutboxMessage` is claimed by at most one replica via `UPDLOCK, READPAST, ROWLOCK` (zero blocking/deadlocks), dispatched in `SequenceNumber` order using contiguous `SendBatchAsync` / `PublishBatchAsync` chunks respecting `MaxBatchPayloadBytes`, and marked `DeliveredAtUtc` guarded by `LockId` — delivering every row once under normal operation.
10. **AC-10 (Pre-Serialized Dispatch, Trace Linking & Retry Backoff):** Given pending `OutboxMessage` rows, `OutboxDeliveryService<TDbContext>` dispatches raw `EnvelopeJsonUtf8` bytes via `IRawBrokerTransportDispatcher` without deserializing payload CLR types or re-running `ISendFilter`/`IPublishFilter`, links delivery OpenTelemetry `Activity` spans via `ActivityLink` to the captured `TraceParent`/`TraceState`, and on transient transport failure increments `AttemptCount`, stores secret-redacted `LastError`, sets exponential backoff `NextAttemptAtUtc`, releases locks on unattempted rows, and recovers when the broker comes back.
11. **AC-11 (Crash Recovery & Graceful Shutdown):** Given a worker that claims outbox rows and crashes before confirming delivery, once `LockedUntilUtc <= now` another replica reclaims and delivers those rows. On graceful host shutdown (`StopAsync`), undelivered claimed locks are released promptly via a bounded 2-second cleanup token.
12. **AC-12 (Bounded Expiration Cleanup):** Given `InboxCleanupService<TDbContext>`, expired `InboxState` rows older than `DuplicateDetectionWindow` (default 3 days) and delivered `OutboxMessage` rows older than `OutboxRetentionWindow` (default 7 days; `null` disables) are purged in bounded batches (`CleanupBatchSize`, default `1000`) while preserving pending rows and rows within retention.
13. **AC-13 (`ITestHarness` Integration & Virtual Time):** Given `AddServiceBrokerTestHarness` (standalone or override mode) combined with `AddEntityFrameworkOutbox<TDbContext>` and SQLite, `await harness.StartAsync()` automatically starts `OutboxDeliveryService<TDbContext>` and `InboxCleanupService<TDbContext>`, delivered outbox messages appear in `harness.Sent` / `harness.Published` / `harness.Consumed`, and polling/backoff/cleanup respect injected `TimeProvider`.
14. **AC-14 (Architecture, Compatibility & Packaging Hygiene):**
    - `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` pass `<EnablePackageValidation>true</EnablePackageValidation>` with zero breaking changes and zero EF Core / SQL dependencies.
    - `ServiceBroker.Net.Outbox.Abstractions` has zero EF Core, SQL, gRPC, or Client dependencies.
    - `ServiceBroker.Net.EntityFrameworkCore` has zero DB-driver (`SqlClient`, `Npgsql`, `Sqlite`), `ServiceBroker.Net.Service`, or `TestBench` dependencies, and enforces an acyclic layered namespace DAG in `ArchitectureGuardTests`.
    - All 5 packable packages pack cleanly via `dotnet pack --configuration Release --no-build` with XML docs and `README.md`.

---

## 3. Architectural Decisions & Preserved Invariants

### Q1. Binary-Compatible Fluent Registration Seam
`IServiceBrokerClientConfigurator` is a public interface without a `Services` property, and `AddServiceBrokerClient` registers `ScopedSendEndpointProvider` and `ScopedPublishEndpoint` **after** invoking `configure(configurator)`.

- Add public `IServiceBrokerClientServiceConfigurator` in `ServiceBroker.Net.Client.Configuration` (`IServiceCollection Services { get; }`, `void ConfigurePostRegistration(Action<IServiceCollection> configure);`).
- Implement it on internal `ServiceBrokerClientConfigurator(IServiceCollection services)`.
- `AddServiceBrokerClient` invokes registered post-registration callbacks in FIFO order after core registrations complete.
- `cfg.AddEntityFrameworkOutbox<TDbContext>(...)` casts `cfg` to `IServiceBrokerClientServiceConfigurator` (throwing `ServiceBrokerConfigurationException` if unsupported), registers EF Core outbox/inbox services, and—when `UseBusOutbox()` is configured—uses `ConfigurePostRegistration` to replace scoped `IPublishEndpoint` and `ISendEndpointProvider` with `OutboxPublishEndpoint<TDbContext>` and `OutboxSendEndpointProvider<TDbContext>` (singleton `IBus` stays untouched).
- `ep.UseEntityFrameworkInbox<TDbContext>()` delegates to existing `IReceiveEndpointConfigurator.AddConsumeFilter<InboxConsumeFilter<TDbContext>>()`.
- Add public marker `IServiceBrokerHostedService : IHostedService` in `ServiceBroker.Net.Client`. Implement it on `ServiceBrokerClientHostedService`, `OutboxDeliveryService<TDbContext>`, and `InboxCleanupService<TDbContext>`. Update `ServiceBrokerTestHarness` to manage `hostedServices.OfType<IServiceBrokerHostedService>()` so bare `ServiceCollection` + `ITestHarness` tests start outbox delivery and inbox cleanup automatically without starting unrelated user `IHostedService`s.

### Q2. Preventing Double-Send Inside Consumer Inbox (`ConsumeContext` vs `AtomicOutgoingBuffer`)
- Add public `ServiceBroker.Net.Client.Extensibility` containing `BrokerOutgoingOperationKind`, `PreparedOutgoingEnvelope`, `IBrokerOutgoingSink`, and `IBrokerConsumeOutgoingScope` (`CurrentSink`, `CurrentConsumeContext`, `CurrentEndpointName`, `PushSink`).
- Make scoped `ConsumeContextAccessor` implement `IBrokerConsumeOutgoingScope` and register `services.AddScoped<IBrokerConsumeOutgoingScope>(static sp => sp.GetRequiredService<ConsumeContextAccessor>())`.
- In `MessageDispatcher.DispatchTypedAsync<TMessage>`:
  - Set/restore `accessor.CurrentEndpointName = endpoint.EndpointName` alongside `accessor.Current = consumeContext`.
  - Pass `ctx as ConsumeContext<TMessage> ?? consumeContext` into consumers from the terminal filter lambda.
- In `ClientConsumeContext<TMessage>.PublishInternalAsync` and `BufferedSendEndpoint.SendInternalAsync`:
  - Inside `_pipeline.ExecuteSingleAsync(...)` terminal, if `accessor.CurrentSink is { } sink`, invoke `await sink.CaptureAsync(ToPreparedEnvelope(...), ct)` and **skip** `_outgoingBuffer.AddPublish(...)` / `_outgoingBuffer.AddSend(...)`.
- `ClientConsumeContext<TMessage>.RespondInternalAsync` stays unchanged — always buffers replies into `AtomicOutgoingBuffer` for `DeliveryAck`.
- Result: Inside `InboxConsumeFilter<TDbContext>`, both `context.*` and DI-injected `IPublishEndpoint`/`ISendEndpointProvider` write solely to `OutboxMessages` (zero piggybacked sends/publishes on `DeliveryAck`, zero double-send). Outside `UseEntityFrameworkInbox`, `CurrentSink` is `null`, preserving broker-atomic `FR-047`.

### Q3. Pre-Serialized Envelope Capture & Raw Transport Dispatch
- **`IBrokerEnvelopePreparer` (Singleton, `BrokerEnvelopePreparer`):** Executes global `ISendFilter`/`IPublishFilter` pipelines, `MessageTypeRegistry` URN resolution, `EnvelopeFactory.Create` (UUIDv7, `sb-*` validation, W3C `traceparent`/`tracestate`, `TimeToLive`), `IMessageSerializer`, and `MaxMessageSizeBytes` checks, forwarding `PreparedOutgoingEnvelope` (including extracted `TraceParent`/`TraceState`) to `IBrokerOutgoingSink` without calling gRPC.
- **`IRawBrokerTransportDispatcher` (Singleton, `RawBrokerTransportDispatcher`):** Exposes `MaxBatchPayloadBytes`, `SendRawBatchAsync`, and `PublishRawBatchAsync`. Submits raw `EnvelopeJsonUtf8` bytes directly to `IBrokerGrpcTransport` (both real gRPC and `InMemoryBrokerGrpcTransport`) with zero CLR payload deserialization and zero re-execution of send/publish filters. Starts an OpenTelemetry `ActivityKind.Producer` span with `ActivityLink`s parsed from `TraceParent`/`TraceState` and records `ServiceBrokerMetrics` using `EndpointName` and `PrimaryMessageType`.
- **`OutboxDeliveryBatcher`:** Sorts claimed rows by `SequenceNumber ASC`, partitions into contiguous runs by `OperationKind` (`Send` vs `Publish`), and chunks each run to stay within `MaxBatchPayloadBytes` (always allowing at least 1 message per chunk). Marks each chunk delivered immediately after its RPC succeeds.

### Q4. Locking, Concurrency & Transaction Semantics

| Approach | Pros | Cons | Decision |
| :--- | :--- | :--- | :--- |
| **Long DB transaction holding `UPDLOCK, READPAST` / `SKIP LOCKED` across gRPC RPCs** | Lock released immediately if TCP drops | Holds SQL connection + row locks across network I/O; drains app DB pool during broker outages; locks SQLite file; cannot commit partial chunk progress or backoff cleanly; conflicts with `SqlServerRetryingExecutionStrategy` | **Rejected** |
| **Short atomic lease-claim (`LockId` + `LockedUntilUtc`) + out-of-tx gRPC dispatch + lock-guarded Ack/Nack update** | Sub-ms DB tx; zero pool starvation during broker outages; works with `SqlServerRetryingExecutionStrategy`, PostgreSQL, and SQLite; per-chunk commits, exponential backoff, graceful shutdown lock release | Crashed worker rows wait up to `LockDuration` (default `30s`) before peer reclaim | **Selected** |

- **Provider-Specific `IOutboxLockStrategy`** (all table/schema/column names dynamically resolved from EF Core `IEntityType` and delimited via `ISqlGenerationHelper.DelimitIdentifier`):
  - `SqlServerOutboxLockStrategy` (`UseSqlServer()`): Single-round-trip CTE `SELECT TOP (@limit) ... WITH (UPDLOCK, READPAST, ROWLOCK)` + `UPDATE ... OUTPUT INSERTED.*`.
  - `PostgresOutboxLockStrategy` (`UsePostgres()`): Single-round-trip `UPDATE ... FROM (... LIMIT @limit FOR UPDATE SKIP LOCKED) ... RETURNING`.
  - `GenericOutboxLockStrategy` (`UseGenericPolling()`): Pure EF Core LINQ candidate select + conditional `ExecuteUpdateAsync` + re-query by `LockId`.
  - `AutoDetectOutboxLockStrategy` (default): Inspects `dbContext.Database.ProviderName` to select SQL Server, PostgreSQL, or Generic automatically.
- **Consumer Inbox Concurrency (`InboxConsumeFilter<TDbContext>`):**
  - Runs inside `dbContext.Database.CreateExecutionStrategy().ExecuteAsync(...)`.
  - Opens a transaction (`IsolationLevel.ReadCommitted` default, configurable) unless one is already active.
  - Fast-path query on `(MessageId, EndpointName)`: if `ProcessedAtUtc != null`, increments duplicate metric and ACKs immediately; if `ProcessedAtUtc == null`, throws transient `OutboxConcurrencyException`.
  - Flushes `InboxState` insert inside the open transaction to hold an exclusive unique-index lock.
  - Racing duplicate catches unique constraint violation via provider-agnostic `EfCoreUniqueConstraintDetector` (SQL Server `2601`/`2627`, PostgreSQL `23505`, SQLite `1555`/`2067`/code `19`, MySQL `1062` — zero DB-driver package dependencies), re-reads `InboxState` (ACKs if `ProcessedAtUtc != null`, retries claim once if winner rolled back).
  - Pushes `EfCoreBrokerOutgoingSink<TDbContext>`, invokes `next(context, ct)`, updates `ProcessedAtUtc`, saves all pending changes, commits atomically, and pulses `OutboxDeliverySignal<TDbContext>`. On any exception, rolls back (reverting even consumer-called `SaveChangesAsync()`), clears `ChangeTracker`, and rethrows.

---

## 4. Database Schema

> **Multi-Provider UTC `DateTime` Rule:** EF Core entity timestamp columns use `DateTime` (`DateTimeKind.Utc`, suffixed `*Utc`) so EF Core translates comparisons, `ORDER BY`, `ExecuteUpdateAsync`, and `ExecuteDeleteAsync` natively across SQL Server (`datetime2`), PostgreSQL (`timestamptz`), and SQLite (`TEXT` sortable ISO-8601). Public `ServiceBroker.Net.Outbox` records expose `DateTimeOffset` (UTC offset `TimeSpan.Zero`), mapped cleanly in `OutboxEntityMapper`.

### Table: `InboxStates` (`InboxState`)
| Column | CLR Type | Null | Constraints |
| :--- | :--- | :---: | :--- |
| `Id` | `long` | No | PK (`PK_InboxStates`), `ValueGeneratedOnAdd` |
| `MessageId` | `Guid` | No | Required |
| `EndpointName` | `string` | No | Required, `MaxLength(256)` |
| `ReceivedAtUtc` | `DateTime` | No | Required (UTC) |
| `ProcessedAtUtc` | `DateTime?` | Yes | Nullable (UTC) |
| `LockId` | `Guid?` | Yes | Nullable |
| `ConcurrencyToken` | `Guid` | No | Required, `IsConcurrencyToken()` |

Indexes:
- `IX_InboxStates_MessageId_EndpointName` — **UNIQUE** `(MessageId, EndpointName)`
- `IX_InboxStates_ProcessedAtUtc` — `(ProcessedAtUtc)` filtered `"ProcessedAtUtc" IS NOT NULL` (when `EnableFilteredIndexes == true`)

### Table: `OutboxMessages` (`OutboxMessage`)
| Column | CLR Type | Null | Constraints |
| :--- | :--- | :---: | :--- |
| `SequenceNumber` | `long` | No | PK (`PK_OutboxMessages`), `ValueGeneratedOnAdd` |
| `MessageId` | `Guid` | No | Required (UUIDv7) |
| `OutboxId` | `Guid?` | Yes | Nullable (Bus Outbox unit-of-work ID) |
| `InboxMessageId` | `Guid?` | Yes | Nullable (source `MessageId` from Consumer Inbox) |
| `InboxEndpointName` | `string?` | Yes | `MaxLength(256)` |
| `OperationKind` | `OutboxOperationKind` | No | Stored as `int` (`1` = `Send`, `2` = `Publish`) |
| `EndpointName` | `string` | No | Required, `MaxLength(256)` (`""` for `Publish`) |
| `PartitionKey` | `string?` | Yes | `MaxLength(256)` |
| `PrimaryMessageType` | `string` | No | Required, `MaxLength(512)` |
| `MessageTypesJson` | `string` | No | Required (JSON array of URN strings) |
| `TraceParent` | `string?` | Yes | `MaxLength(128)` |
| `TraceState` | `string?` | Yes | `MaxLength(1024)` |
| `EnvelopeJsonUtf8` | `byte[]` | No | Required (canonical v1.0 UTF-8 JSON `MessageEnvelope`) |
| `CreatedAtUtc` | `DateTime` | No | Required (UTC) |
| `DeliveredAtUtc` | `DateTime?` | Yes | Nullable (UTC) |
| `LockId` | `Guid?` | Yes | Nullable |
| `LockedUntilUtc` | `DateTime?` | Yes | Nullable (UTC) |
| `AttemptCount` | `int` | No | Required, default `0` |
| `NextAttemptAtUtc` | `DateTime?` | Yes | Nullable (UTC) |
| `LastError` | `string?` | Yes | `MaxLength(2048)` (secret-redacted) |

Indexes (filtered when `OutboxModelOptions.EnableFilteredIndexes == true`; customizable via `*IndexFilter` overrides):
- `IX_OutboxMessages_Pending` — `(SequenceNumber, NextAttemptAtUtc, LockedUntilUtc)` filtered `"DeliveredAtUtc" IS NULL`
- `IX_OutboxMessages_DeliveredAtUtc` — `(DeliveredAtUtc)` filtered `"DeliveredAtUtc" IS NOT NULL`
- `IX_OutboxMessages_LockId` — `(LockId)` filtered `"LockId" IS NOT NULL`

---

## 5. DI Lifetimes, Hosting & Namespace DAGs

### DI Lifetimes (`ValidateScopes` / `ValidateOnBuild` Safe)
| Service | Lifetime | Notes |
| :--- | :--- | :--- |
| `IBrokerEnvelopePreparer` (`BrokerEnvelopePreparer`) | `Singleton` | Delegates to `OutgoingMessagePipeline` with per-call `IServiceProvider`. |
| `IRawBrokerTransportDispatcher` (`RawBrokerTransportDispatcher`) | `Singleton` | Wraps `IBrokerGrpcTransport` & `ServiceBrokerClientOptions`. |
| `IBrokerConsumeOutgoingScope` (`ConsumeContextAccessor`) | `Scoped` | Per-consume/request scope. |
| `EfCoreOutboxOptions<TDbContext>` | `Singleton` | Validated eagerly during registration. |
| `IOutboxLockStrategy` holder (per `TDbContext`) | `Singleton` | Stateless; receives `DbContext` per call (no captive `DbContext`). |
| `OutboxDeliverySignal<TDbContext>` | `Singleton` | `TimeProvider`-aware async wakeup signal. |
| `EfCoreOutboxMessageBuffer<TDbContext>` / `IOutboxMessageBuffer` | `Scoped` | Generates one `OutboxId` (UUIDv7) per scope. |
| `EfCoreOutboxStore<TDbContext>` / `EfCoreInboxStore<TDbContext>` | `Scoped` | Also registered as `IOutboxStore` / `IInboxStore` via `TryAddScoped`. |
| `InboxConsumeFilter<TDbContext>` | `Scoped` | Fresh `TDbContext` per consume attempt. |
| `OutboxPublishEndpoint<TDbContext>` / `OutboxSendEndpointProvider<TDbContext>` | `Scoped` | Registered via `ConfigurePostRegistration` only when `UseBusOutbox()` is called. |
| `OutboxDeliveryService<TDbContext>` | `Singleton` | Register concrete singleton **once**; forward `IOutboxDeliveryService` to that instance via `sp.GetRequiredService<OutboxDeliveryService<TDbContext>>()`. Register `IHostedService` forwarding to that same singleton only when `!options.DisableDeliveryService`. Creates a fresh `AsyncServiceScope` per poll cycle. |
| `InboxCleanupService<TDbContext>` | `Singleton` | Register `IHostedService` forwarding only when `!options.DisableInboxCleanupService`. Creates a fresh `AsyncServiceScope` per sweep. |

### Layered Namespace DAG (`ServiceBroker.Net.EntityFrameworkCore`)
- `ServiceBroker.Net.EntityFrameworkCore.Entities` -> `[]`
- `ServiceBroker.Net.EntityFrameworkCore.Configuration` -> `[Entities]`
- `ServiceBroker.Net.EntityFrameworkCore.Locking` -> `[Entities]`
- `ServiceBroker.Net.EntityFrameworkCore.Stores` -> `[Entities, Configuration, Locking]`
- `ServiceBroker.Net.EntityFrameworkCore.Runtime` -> `[Entities, Configuration, Locking, Stores]`
- `ServiceBroker.Net.EntityFrameworkCore` (root) -> `[Configuration, Locking, Stores, Runtime]`

---

## 6. Edge Cases, Error Handling & Security

- **Fail-Fast Validation:** Validate `QueryDelay > 0`, `QueryMessageLimit` in `[1, 10_000]`, `LockDuration > 0`, `DuplicateDetectionWindow > 0`, `OutboxRetentionWindow is null or >= 0`, `InboxCleanupInterval > 0`, `CleanupBatchSize` in `[1, 50_000]`, `DeliveryRetryBaseDelay > 0`, `DeliveryRetryMaxDelay >= DeliveryRetryBaseDelay`. Reject duplicate `AddEntityFrameworkOutbox<TDbContext>` for the same `TDbContext` and reject `UseBusOutbox()` on more than one `TDbContext` with `ServiceBrokerConfigurationException`.
- **Missing Model Configuration:** Validate `dbContext.Model` in-memory during `OutboxDeliveryService.StartAsync` (without opening a DB connection, preserving `FR-024`) and throw an actionable `ServiceBrokerConfigurationException` naming the missing entity and `DbContext` type.
- **Consumer Calling `SaveChangesAsync()` Mid-Handler:** Supported transparently inside `InboxConsumeFilter`'s open transaction; rolls back completely if the consumer subsequently throws.
- **Already-Open Outer Transaction:** When `dbContext.Database.CurrentTransaction != null`, participate without calling `CommitAsync`/`RollbackAsync` on the caller's transaction.
- **Polymorphic Multi-Group Endpoints:** `InboxState` deduplicates by `(MessageId, EndpointName)`. Consumers bound to *different* polymorphic interfaces of the same concrete message on a single endpoint execute in separate `MessageDispatcher` groups; document using distinct endpoints with `UseEntityFrameworkInbox`.
- **Request/Response Duplicate Redelivery:** First execution commits reply via `DeliveryAck`. If `DeliveryAck` is lost after DB commit and redelivered, `InboxConsumeFilter` skips re-execution and ACKs with no response (avoiding duplicate side effects).
- **Redaction & SQL Safety (`NFR-011`):** Scrub `OutboxMessage.LastError` with `SensitiveDataRedactor.ScrubSecrets(...)` and truncate to `2048` chars. Parameterize every SQL value and delimit every EF-metadata identifier via `ISqlGenerationHelper.DelimitIdentifier`. Never log payloads.
- **Idempotent Lifecycle:** Guard `StartAsync`/`StopAsync` with `Interlocked` flags in both hosted services so dual invocation (`IHost` + `ITestHarness.StartAsync()`) never spawns duplicate loops.

---

## 7. Execution Rules & 6-Wave Breakdown

1. **Sequential Implementers (`Workspace: "inherit"`):** Waves 1–5 MUST run sequentially via `dotnet-implementer` in `Workspace: "inherit"`.
2. **Sequential Wave Gates:** After every wave, confirm `dotnet --version` starts with `10.`, then run `dotnet format --verify-no-changes --no-restore`, `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`), and `dotnet test --no-build --filter TestCategory=Unit` (plus `dotnet restore` when projects/packages change, and markdown/link checks in Wave 4).
3. **Final Gate & Parallel Dual Review (Wave 6):** Audit XML docs and Wave 4's package READMEs, run Release build/pack/nuspec checks across all 5 packable packages, LF checks, unit tests (and SQL Server integration tests when Docker is available), then parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major).
4. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Subagent | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-client-seams-and-outbox-abstractions.md`](./wave-1-client-seams-and-outbox-abstractions.md) | `dotnet-implementer` (sequential) | Additive `Client` seams, `Testing` hosted-service hook, `ServiceBroker.Net.Outbox.Abstractions`, `Directory.Build.props`, `ServiceBroker.Net.slnx`, Wave 1 unit tests. | Restore + Format + Build + Pack check + Unit tests |
| **Wave 2** | [`wave-2-efcore-model-and-lock-strategies.md`](./wave-2-efcore-model-and-lock-strategies.md) | `dotnet-implementer` (sequential) | EF Core `10.0.x` CPM entries, `ServiceBroker.Net.EntityFrameworkCore` scaffold, entities, model config, provider lock strategies, stores, Wave 2 unit tests. | Restore + Format + Build + Unit tests |
| **Wave 3** | [`wave-3-outbox-decorators-inbox-and-workers.md`](./wave-3-outbox-decorators-inbox-and-workers.md) | `dotnet-implementer` (sequential) | Bus Outbox decorators, `InboxConsumeFilter<TDbContext>`, `OutboxDeliveryBatcher`, `OutboxDeliveryService<TDbContext>`, `InboxCleanupService<TDbContext>`, fluent registration extensions. | Format + Build + Unit tests |
| **Wave 4** | [`wave-4-documentation-and-readmes.md`](./wave-4-documentation-and-readmes.md) | `dotnet-implementer` (sequential) | Complete NuGet `README.md`s for `Outbox.Abstractions` & `EntityFrameworkCore`; update root, `Abstractions`, `Client`, and `Testing` `README.md`s. | Link/LF check + Format + Build |
| **Wave 5** | [`wave-5-tests-and-architecture-guards.md`](./wave-5-tests-and-architecture-guards.md) | `dotnet-implementer` (sequential) | `ArchitectureGuardTests` DAG/isolation guards, full SQLite + `ITestHarness` unit/component suites, real SQL Server Testcontainers integration suite. | Format + Build + Unit tests (+ Integration if Docker online) |
| **Wave 6** | [`wave-6-packaging-verification-and-review.md`](./wave-6-packaging-verification-and-review.md) | Gate + `dotnet-reviewer` & `dotnet-clean-reviewer` (parallel, read-only) | XML doc/README audit, Release gate + all-5 `.nupkg`/`.nuspec` verification, LF check, parallel dual review + up to 3 fix rounds, roadmap status update. | Full gate + Dual `PASS` |
