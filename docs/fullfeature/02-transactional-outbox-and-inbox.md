# 02 — Transactional Outbox & Consumer Inbox (`ServiceBroker.Net.EntityFrameworkCore`) [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented in [`src/ServiceBroker.Net.Outbox.Abstractions`](../../src/ServiceBroker.Net.Outbox.Abstractions/ServiceBroker.Net.Outbox.Abstractions.csproj) and [`src/ServiceBroker.Net.EntityFrameworkCore`](../../src/ServiceBroker.Net.EntityFrameworkCore/ServiceBroker.Net.EntityFrameworkCore.csproj) (see execution plan [`docs/fullfeature/2/`](./2/README.md)). |
| **Priority** | **#2** (`v2.1` Adoption Essentials) |
| **Estimated Adoption Multiplier** | **10 / 10** — Solves the single hardest distributed-systems problem left open by `ADR-011` (atomically saving domain DB changes + publishing messages, plus automatic idempotent deduplication). |
| **Relative Effort** | `L` |
| **Target Projects / Packages** | New packable NuGets: `src/ServiceBroker.Net.Outbox.Abstractions` (provider-agnostic contracts) and `src/ServiceBroker.Net.EntityFrameworkCore` (EF Core integration). |
| **Dependencies** | [`01-in-memory-test-harness.md`](./01-in-memory-test-harness.md) (for fast outbox/inbox tests). |
| **Breaking-Change Risk** | Low (purely additive client-side packages; zero changes to `ServiceBroker.Net.Service` or `Abstractions` wire contract). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

Per [`docs/spec/00-project-overview.md`](../spec/00-project-overview.md), `ServiceBroker.Net.Service` gives atomic *broker-to-broker* consume-and-forward (`FR-047`), but because `ServiceBroker.Net.Client` intentionally holds no SQL transaction to the application's domain database (`ADR-011`), applications currently suffer from the dual-write problem:
- Saving an `Order` to the app DB and calling `PublishAsync(new OrderCreated(...))` can leave the DB committed and the event lost (or vice versa).
- At-least-once redelivery requires every team to hand-roll idempotency tables keyed by `MessageId`.

MassTransit's EF Core Transactional Outbox (`AddEntityFrameworkOutbox<TDbContext>` + `UseBusOutbox`) and Consumer Inbox are among its most-cited reasons for production adoption.

> **ADR Alignment (`ADR-011` / `ADR-001`):** Outbox/Inbox tables live strictly in the **client application's own domain database** (PostgreSQL, SQL Server, SQLite, MySQL, etc.) — **never** inside `ServiceBroker.Net.Service`'s `[sb]` schema and never as a broker queue table.

---

## 2. Architecture & Design

### 2.1 Bus Outbox (Producer Side)
1. When an application resolves `IPublishEndpoint` / `ISendEndpointProvider` inside a DI scope participating in a `DbContext` unit of work, the **scoped outbox decorator** captures outgoing messages into the `DbContext`'s `OutboxMessage` `DbSet` instead of immediately calling gRPC.
2. `DbContext.SaveChangesAsync()` commits domain entities **and** outbox rows in a single local ACID transaction.
3. A background **`OutboxDeliveryService<TDbContext>`** periodically drains pending batches (using optimistic locking / `UPDLOCK, READPAST` on SQL Server or `FOR UPDATE SKIP LOCKED` on PostgreSQL via pluggable `IOutboxLockStrategy`), dispatches them to `ServiceBroker.Net.Service` via `SendBatchAsync` / `PublishBatchAsync`, and marks them delivered (`DeliveredAtUtc`).

### 2.2 Consumer Inbox (Consumer Side)
1. A global/endpoint **`InboxConsumeFilter<TDbContext>`** checks `(MessageId, ConsumerOrEndpointName)` inside a unique-constrained `InboxState` table in the consumer's `DbContext`.
2. If already marked `ProcessedAtUtc`, the filter short-circuits and ACKs immediately (idempotent deduplication).
3. Otherwise, the consumer executes, writes domain entities + downstream `OutboxMessage` rows + `InboxState.ProcessedAtUtc`, and commits all three in **one atomic domain DB transaction**.
4. A background cleanup loop purges rows older than `DuplicateDetectionWindow` (default 3 days).

---

## 3. Public API & Schema Design

### Entities (`ServiceBroker.Net.Outbox.Abstractions` / `ServiceBroker.Net.EntityFrameworkCore`)
- `InboxState`: `MessageId` (`Guid`), `EndpointName` (`string`), `ReceivedAtUtc`, `ProcessedAtUtc`, `LockId`, `RowVersion` / concurrency token.
- `OutboxMessage`: `SequenceNumber` (`long` identity), `MessageId` (`Guid`), `OutboxId` (`Guid?`), `InboxMessageId` (`Guid?`), `OperationKind` (`Send` / `Publish`), `EndpointName`, `PartitionKey`, `MessageTypesJson`, `EnvelopeJsonUtf8`, `CreatedAtUtc`, `DeliveredAtUtc`, `AttemptCount`, `LastError`.

### Fluent Registration
```csharp
builder.Services.AddServiceBrokerClient(cfg =>
{
    cfg.UseBrokerService(opt => { ... });
    cfg.AddEntityFrameworkOutbox<OrdersDbContext>(o =>
    {
        o.QueryDelay = TimeSpan.FromSeconds(1);
        o.DuplicateDetectionWindow = TimeSpan.FromDays(3);
        o.UseBusOutbox(); // Intercept scoped IPublishEndpoint / ISendEndpointProvider
        o.UseSqlServer(); // or UsePostgres() / UseGenericPolling()
    });
    cfg.ReceiveEndpoint("orders", ep =>
    {
        ep.UseEntityFrameworkInbox<OrdersDbContext>();
        ep.ConfigureConsumer<OrderConsumer>();
    });
});
```

### Model Builder Extension
- `modelBuilder.AddServiceBrokerOutboxInboxEntities(options => options.Schema = "messaging")`

---

## 4. Ordered Implementation Waves

1. **Wave 1 — `ServiceBroker.Net.Outbox.Abstractions`:**
   - Define `IOutboxStore`, `IInboxStore`, `IOutboxMessageBuffer`, `OutboxMessageRecord`, `InboxStateRecord`, and `OutboxOptions`.
2. **Wave 2 — `ServiceBroker.Net.EntityFrameworkCore` Entities & Model Config:**
   - Add `DbContext` entity configurations, unique indexes, provider-specific lock strategies (SQL Server `READPAST`, PostgreSQL `SKIP LOCKED`, generic fallback for SQLite/tests).
3. **Wave 3 — Scoped Decorators, Inbox Filter & Delivery Worker:**
   - Implement `OutboxPublishEndpoint` / `OutboxSendEndpointProvider` decorators (preserving `MessageId`, `CorrelationId`, `CausationId`, `PartitionKey`, headers, and W3C `traceparent`).
   - Implement `InboxConsumeFilter<TDbContext>`, `OutboxDeliveryService<TDbContext>` (supporting multi-replica safe delivery + backoff on broker outage), and `InboxCleanupService<TDbContext>`.
4. **Wave 4 — Multi-Provider Tests & Packaging:**
   - Unit/In-memory tests with SQLite + `ITestHarness` (Feature `01`).
   - Real SQL Server Testcontainers integration tests verifying multi-replica `READPAST` locking, crash recovery, and zero duplicate side effects.

---

## 5. Risks & Guardrails

- **Transaction Scope Conflict with Broker-Held `ACK`:** Document clearly that when `UseEntityFrameworkInbox` commits outgoing messages to the *domain DB outbox*, those messages are intentionally sent via `OutboxDeliveryService` rather than piggybacked on the gRPC `DeliveryAck` frame (avoiding double-send).
- **W3C Trace Context Continuity:** Persist `traceparent` / `tracestate` headers in `EnvelopeJsonUtf8` so outbox delivery creates linked OpenTelemetry spans.
- **Keep `Abstractions` & `Client` Clean:** Zero EF Core dependencies inside `ServiceBroker.Net.Abstractions` or `ServiceBroker.Net.Client`.
- **Large Outbox Backlog:** Enforce bounded batch sizes (`QueryMessageLimit`, default `100`) and indexed `WHERE DeliveredAtUtc IS NULL` filtered index so polling never scans historical rows.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit (`ServiceBroker.Net.Tests`)** | Outbox buffering/rollback when `SaveChangesAsync` fails, duplicate `MessageId` skip in Inbox, expired `DuplicateDetectionWindow` cleanup, `traceparent` header preservation, `OutboxDeliveryService` retry/backoff on transient transport error. |
| **Integration (SQL Server)** | Concurrent multi-replica `OutboxDeliveryService` instances deliver each row exactly once; crash after DB commit before gRPC send recovers cleanly; consumer crash mid-handler rolls back domain entity + inbox row atomically. |
| **Pack Gate** | `dotnet pack --no-build` for both new packages with `README.md` and XML docs. |
