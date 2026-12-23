# Wave 4 — Documentation & `README.md` Updates

## Goal

Create complete NuGet package `README.md` documentation for both new packages and update all relevant repository `README.md` files to document Feature #2 (`ServiceBroker.Net.Outbox.Abstractions` and `ServiceBroker.Net.EntityFrameworkCore`).

---

## Package `README.md` Files to Create / Complete

1. **`src/ServiceBroker.Net.Outbox.Abstractions/README.md`:**
   - Package purpose and `ADR-011` / `ADR-001` placement guarantee (outbox/inbox tables live strictly in the client application's own domain database, never in `ServiceBroker.Net.Service`'s `[sb]` schema).
   - Zero EF Core, SQL, gRPC, or Client dependency guarantee.
   - Public contract overview (`IOutboxStore`, `IInboxStore`, `IOutboxMessageBuffer`, `IOutboxDeliveryService`, `OutboxMessageRecord`, `InboxStateRecord`, `OutboxOperationKind`, `OutboxConcurrencyException`).
   - `OutboxOptions` defaults table (`QueryDelay`, `QueryMessageLimit`, `LockDuration`, `DuplicateDetectionWindow`, `OutboxRetentionWindow`, `InboxCleanupInterval`, `CleanupBatchSize`, `DeliveryRetryBaseDelay`, `DeliveryRetryMaxDelay`, `DisableDeliveryService`, `DisableInboxCleanupService`).
   - `ServiceBrokerOutboxMetrics` instruments attached to `ServiceBrokerMetrics.Meter`.
   - Links to repository root and `ServiceBroker.Net.EntityFrameworkCore` docs.

2. **`src/ServiceBroker.Net.EntityFrameworkCore/README.md`:**
   - Package overview and bring-your-own-driver note (depends only on `Microsoft.EntityFrameworkCore.Relational` — zero bundled `SqlClient`, `Npgsql`, or `Sqlite` driver dependencies).
   - Model configuration & EF Core migration setup (`modelBuilder.AddServiceBrokerOutboxInboxEntities(...)`, schema/table customization, `EnableFilteredIndexes` and `*IndexFilter` overrides for custom naming conventions / MySQL).
   - Fluent DI quickstart (`AddEntityFrameworkOutbox<TDbContext>`, `UseBusOutbox()`, `ep.UseEntityFrameworkInbox<TDbContext>()`, and global `cfg.UseEntityFrameworkInbox<TDbContext>()`).
   - Pluggable lock strategy comparison table (`UseSqlServer()` CTE `UPDLOCK, READPAST, ROWLOCK`, `UsePostgres()` `FOR UPDATE SKIP LOCKED`, `UseGenericPolling()` conditional `ExecuteUpdateAsync`, auto-detection, and custom `UseLockStrategy<TStrategy>()`).
   - Explicit behavioral note on **zero double-send vs `DeliveryAck`**: inside `UseEntityFrameworkInbox<TDbContext>`, both `context.*` and DI-injected `IPublishEndpoint`/`ISendEndpointProvider` write exclusively to `OutboxMessages` (zero piggybacked `downstream_sends`/`downstream_publishes` on `DeliveryAck`), while `context.RespondAsync(...)` remains buffered on `DeliveryAck` for Request/Response replies.
   - Retry/backoff, crash recovery (`LockDuration`), graceful shutdown lock release, and retention/cleanup options (`DuplicateDetectionWindow`, `OutboxRetentionWindow`, `null` to disable).
   - Polymorphic multi-group endpoint note (use distinct receive endpoints with `UseEntityFrameworkInbox`).
   - Testing snippet combining `ITestHarness` (`ServiceBroker.Net.Testing`) with SQLite and `TimeProvider`.

---

## Existing Repository `README.md` Files to Update

1. **`README.md` (repository root):**
   - Add `ServiceBroker.Net.Outbox.Abstractions` and `ServiceBroker.Net.EntityFrameworkCore` to the **Repository Projects** table (do **not** add NuGet badges pointing to unpublished packages until actually published).
   - Add `ServiceBroker.Net.Outbox` and `ServiceBroker.Net.EntityFrameworkCore` (and additive `ServiceBroker.Net.Client.Extensibility`) entries to the **Namespace Quick Reference**.
   - Add package installation references (`dotnet add package`) marked appropriately alongside existing packages, plus a concise **Transactional Outbox & Consumer Inbox** quickstart snippet.
   - Keep all existing badges, links, formatting, and LF line endings intact.
2. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Add cross-links to `ServiceBroker.Net.Outbox.Abstractions` and `ServiceBroker.Net.EntityFrameworkCore` under **Documentation & Resources**.
3. **`src/ServiceBroker.Net.Client/README.md`:**
   - Add cross-links and a brief note on `AddEntityFrameworkOutbox<TDbContext>` / `UseEntityFrameworkInbox<TDbContext>` under **Documentation & Resources**.
   - Note the additive `ServiceBroker.Net.Client.Extensibility` namespace (`IBrokerOutgoingSink`, `IBrokerConsumeOutgoingScope`, `IBrokerEnvelopePreparer`, `IRawBrokerTransportDispatcher`, `IServiceBrokerClientServiceConfigurator`, `IServiceBrokerHostedService`).
4. **`src/ServiceBroker.Net.Testing/README.md`:**
   - Add a short note and link explaining that `ITestHarness` automatically starts and stops `OutboxDeliveryService<TDbContext>` and `InboxCleanupService<TDbContext>` via `IServiceBrokerHostedService` when testing EF Core outbox/inbox flows with SQLite.

---

## Wave 4 Gate

1. Verify all created/updated `README.md` files are UTF-8 without BOM, use LF line endings (`HasCrlf=False`, `EndsWithLf=True`), have zero trailing whitespace lines, and have zero broken relative markdown links.
2. Run sequentially:
   - `dotnet --version` (confirm `10.x`)
   - `dotnet format --verify-no-changes --no-restore`
   - `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
