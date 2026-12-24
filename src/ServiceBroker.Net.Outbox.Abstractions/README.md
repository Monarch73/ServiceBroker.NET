# ServiceBroker.Net.Outbox.Abstractions

Provider-agnostic transactional outbox and consumer inbox contracts, immutable records, options, exceptions, and OpenTelemetry metrics for [**ServiceBroker.NET**](../../README.md).

## Architectural Placement (`ADR-011` / `ADR-001`)

Outbox and inbox tables **always** live strictly inside the **client application's own domain database**—never inside `ServiceBroker.Net.Service`'s `[sb]` schema. This package defines only storage-independent contracts so client applications can eliminate dual-writes and deduplicate incoming messages locally without adding SQL credentials or broker schema coupling to `ServiceBroker.Net.Service`.

## Zero Heavy Dependencies

`ServiceBroker.Net.Outbox.Abstractions` references **only** [`ServiceBroker.Net.Abstractions`](../ServiceBroker.Net.Abstractions/README.md). It has:

- **Zero** Entity Framework Core dependencies
- **Zero** SQL or database-driver dependencies (`SqlClient`, `Npgsql`, `Sqlite`, etc.)
- **Zero** gRPC or Protobuf dependencies
- **Zero** `ServiceBroker.Net.Client` runtime dependencies

## Installation

> **Upcoming NuGet package:** `ServiceBroker.Net.Outbox.Abstractions` is configured for packaging (`outbox/v*` releases) and has not yet been published to NuGet.org. Until published, add a project reference directly in your repository:

```xml
<ProjectReference Include="..\path\to\src\ServiceBroker.Net.Outbox.Abstractions\ServiceBroker.Net.Outbox.Abstractions.csproj" />
```

Once published:

```bash
dotnet add package ServiceBroker.Net.Outbox.Abstractions
```

## Public Contract Overview

All types live in the `ServiceBroker.Net.Outbox` namespace:

| Type | Kind | Purpose |
| :--- | :--- | :--- |
| `IOutboxStore` | `interface` | Atomically claims pending batches (`ClaimBatchAsync`), marks delivered (`MarkDeliveredAsync`), records failures with backoff (`RecordDeliveryFailureAsync`), releases unattempted leases (`ReleaseLockAsync`), atomically cancels committed pending unlocked scheduled rows (`TryCancelScheduledAsync`), and purges expired delivered rows (`PurgeDeliveredAsync`). |
| `IInboxStore` | `interface` | Queries deduplication state by `(MessageId, EndpointName)` (`FindAsync`) and purges expired processed inbox records (`PurgeExpiredAsync`). |
| `IOutboxMessageBuffer` | `interface` | Scoped unit-of-work buffer staging `OutboxMessageRecord` entries (`EnqueueAsync`) and removing uncommitted scheduled entries (`TryRemoveScheduled`) before persistence. |
| `IOutboxDeliveryService` | `interface` | On-demand delivery trigger (`DeliverNextBatchAsync`) allowing hosts or deterministic tests to flush one batch of pending outbox messages. |
| `OutboxMessageRecord` | `sealed record` | Immutable snapshot of a persisted outbox row (`SequenceNumber`, `MessageId`, `OutboxId`, `InboxMessageId`, `InboxEndpointName`, `OperationKind`, `EndpointName`, `PartitionKey`, `PrimaryMessageType`, `MessageTypes`, `EnvelopeJsonUtf8`, `CreatedAtUtc`, `DeliveredAtUtc`, `LockId`, `LockedUntilUtc`, `AttemptCount`, `NextAttemptAtUtc`, `LastError`, `TraceParent`, `TraceState`, `ScheduleTokenId`, `ScheduledEnqueueTimeUtc`). |
| `InboxStateRecord` | `sealed record` | Immutable snapshot of a consumer inbox deduplication record (`Id`, `MessageId`, `EndpointName`, `ReceivedAtUtc`, `ProcessedAtUtc`, `LockId`, `ConcurrencyToken`). |
| `OutboxOperationKind` | `enum` | Outgoing operation kind persisted in the outbox (`Send = 1`, `Publish = 2`). |
| `OutboxConcurrencyException` | `sealed class` | Exception (deriving from `ServiceBrokerException`) thrown on transient concurrency conflicts such as an in-flight duplicate delivery on the same inbox key. |

## `OutboxOptions` Defaults

Provider packages (such as `ServiceBroker.Net.EntityFrameworkCore`) derive their configuration options from `OutboxOptions`:

| Property | Default | Description |
| :--- | :--- | :--- |
| `QueryDelay` | `1s` (`DefaultQueryDelay`) | Polling delay between outbox delivery sweeps when idle. |
| `QueryMessageLimit` | `100` (`DefaultQueryMessageLimit`) | Maximum number of pending outbox messages claimed per poll cycle. |
| `LockDuration` | `30s` (`DefaultLockDuration`) | Lease duration assigned when claiming pending outbox messages. |
| `DuplicateDetectionWindow` | `3d` (`DefaultDuplicateDetectionWindow`) | Retention window for processed consumer inbox records used for duplicate detection. |
| `OutboxRetentionWindow` | `7d` (`DefaultOutboxRetentionWindow`) | Retention window for delivered outbox messages before cleanup. Set to `null` to disable purging. |
| `InboxCleanupInterval` | `1h` (`DefaultInboxCleanupInterval`) | Interval between background inbox and outbox cleanup sweeps. |
| `CleanupBatchSize` | `1000` (`DefaultCleanupBatchSize`) | Maximum number of rows purged in a single cleanup batch. |
| `DeliveryRetryBaseDelay` | `1s` (`DefaultDeliveryRetryBaseDelay`) | Base exponential backoff delay applied after a failed delivery attempt. |
| `DeliveryRetryMaxDelay` | `60s` (`DefaultDeliveryRetryMaxDelay`) | Maximum exponential backoff delay cap for failed delivery attempts. |
| `DisableDeliveryService` | `false` | When `true`, suppresses automatic registration of the background outbox delivery hosted service. |
| `DisableInboxCleanupService` | `false` | When `true`, suppresses automatic registration of the background inbox/outbox cleanup hosted service. |

## OpenTelemetry Metrics (`ServiceBrokerOutboxMetrics`)

All instruments are `Counter<long>` metrics attached directly to `ServiceBrokerMetrics.Meter` (`"ServiceBroker.Net"`):

| Constant | Instrument Name | Unit | Tag | Description |
| :--- | :--- | :--- | :--- | :--- |
| `OutboxEnqueuedName` | `servicebroker.outbox.enqueued` | `{message}` | `servicebroker.outbox.operation` (`Send` / `Publish`) | Total outgoing messages staged in the transactional outbox. |
| `OutboxDeliveredName` | `servicebroker.outbox.delivered` | `{message}` | `servicebroker.outbox.operation` (`Send` / `Publish`) | Total transactional outbox messages delivered to the broker. |
| `OutboxDeliveryFailuresName` | `servicebroker.outbox.delivery_failures` | `{message}` | `servicebroker.outbox.operation` (`Send` / `Publish`) | Total failed transactional outbox delivery attempts. |
| `InboxProcessedName` | `servicebroker.inbox.processed` | `{message}` | `messaging.destination.name` | Total consumer messages processed and committed with inbox deduplication. |
| `InboxDuplicatesSkippedName` | `servicebroker.inbox.duplicates_skipped` | `{message}` | `messaging.destination.name` | Total duplicate consumer deliveries skipped by the inbox. |
| `InboxPurgedName` | `servicebroker.inbox.purged` | `{row}` | *(none)* | Total expired consumer inbox rows purged by cleanup sweeps. |
| `OutboxPurgedName` | `servicebroker.outbox.purged` | `{row}` | *(none)* | Total delivered outbox rows purged by cleanup sweeps. |

## Documentation & Resources

- **EF Core Provider Package:** [`ServiceBroker.Net.EntityFrameworkCore`](../ServiceBroker.Net.EntityFrameworkCore/README.md)
- **Abstractions Package:** [`ServiceBroker.Net.Abstractions`](../ServiceBroker.Net.Abstractions/README.md)
- **Client SDK Package:** [`ServiceBroker.Net.Client`](../ServiceBroker.Net.Client/README.md)
- **Repository Root & Quickstart:** [`ServiceBroker.NET`](../../README.md)
- **Feature Specification:** [`docs/fullfeature/02-transactional-outbox-and-inbox.md`](../../docs/fullfeature/02-transactional-outbox-and-inbox.md)
- **Architecture & ADRs:** [`docs/spec`](../../docs/spec/README.md)
- **License:** [MIT](../../LICENSE)
