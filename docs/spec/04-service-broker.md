# 04 - Service Broker Integration

**Document ID:** `SPEC-04`
**Status:** Draft (Specification v2.0 — Client–Server Architecture)
**Scope:** Exact mapping between ServiceBroker.NET concepts and Microsoft SQL Server Service Broker primitives inside **`ServiceBroker.Net.Service`** (`ADR-011`), object naming conventions, T-SQL contracts, lifecycle state machines, provisioning, permissions, and migrations.

> **Architecture Boundary (`ADR-011`):** All SQL Server Service Broker T-SQL operations, metadata tables, dialog pools, queues, and connections documented in this specification execute **exclusively inside `ServiceBroker.Net.Service`** (with read-only/fault-injection inspection also available to the non-production `ServiceBroker.Net.TestBench` container). `ServiceBroker.Net.Client` connects solely to `ServiceBroker.Net.Service` over gRPC and never touches SQL Server directly.

---

## 1. Native Service Broker vs. Framework Layer

Service Broker is **not** an AMQP/RabbitMQ broker. It is a transactional, dialog-oriented, guaranteed-delivery messaging subsystem inside SQL Server.

### 1.1 Five Architectural Realities Driving This Design

Every major design choice in ServiceBroker.NET directly addresses five concrete SQL Server Service Broker realities:

1. **Stateful Dialog Lifecycle & Reuse (No Per-Message Dialogs):** Opening a dialog per message (`BEGIN DIALOG` -> `SEND` -> `END CONVERSATION`) creates 2 `sys.conversation_endpoints` rows per message (retained ~30 minutes in `CD` state), doubles queue traffic with `EndDialog` acknowledgements, and causes `DI` leaks / `tempdb` inflation if handshakes are missed. ServiceBroker.NET therefore **reuses pooled dialogs** (`[sb].[DialogPool]`) with periodic graceful rotation while draining `EndDialog` and `Error` system messages on **both** target queues and the initiator bus queue (`[sb].[q_{service}_bus]`)—and strictly forbids `END CONVERSATION WITH CLEANUP` in automated runtime code (Section 5, [ADR-003](adr/ADR-003.md)).
2. **Conversation Group Lock Partitioning (Preventing `RECEIVE` Serialization):** When `RECEIVE` dequeues a message, SQL Server takes an **exclusive lock on the entire `conversation_group_id`** until `COMMIT`/`ROLLBACK`. If all messages share a single dialog (or dialogs linked via `RELATED_CONVERSATION_GROUP`), all concurrent `RECEIVE` workers serialize onto 1 active thread! ServiceBroker.NET therefore **partitions traffic across `N = DialogPoolSize` independent dialogs** (each getting its own `conversation_group_id`), enabling `N`-way parallel `RECEIVE` consumption while optionally hashing `PartitionKey` onto a deterministic conversation group for strict FIFO ordering (Section 6, [09 - Performance](09-performance.md), [ADR-004](adr/ADR-004.md)).
3. **Native `POISON_MESSAGE_HANDLING` vs. Framework Retries & DLQ:** SQL Server automatically sets `STATUS = OFF` on an **entire queue** after **5 consecutive rollbacks** of transactions containing `RECEIVE`—halting healthy messages too. Because that counter is queue-wide across concurrent workers and replicas while `PoisonMessageGuard` tracks rollbacks per process, ServiceBroker.NET defaults **endpoint queues** to `POISON_MESSAGE_HANDLING (STATUS = OFF)` (`EnableNativePoisonMessageHandling = false`, configurable opt-in to `true`), while retaining `POISON_MESSAGE_HANDLING (STATUS = ON)` on **dead-letter and system queues** (`q_<broker>_bus`, `q_retry`, `q_scheduler`, `q_tsql_initiator`, `q_reply_*`). **T-SQL savepoints**, **framework-managed retry counters**, **in-process `PoisonMessageGuard` (`< 5` threshold)**, and **native Service Broker DLQ queues** isolate failures cleanly (Section 4 & 7.5–7.6, [08 - Reliability](08-reliability.md), [ADR-008](adr/ADR-008.md)).
4. **1-to-Many Publish/Subscribe Over Strictly 1-to-1 Dialogs:** Every Service Broker dialog is strictly **1-to-1** between one initiating service and one target service; there are no native topics or exchanges. ServiceBroker.NET realizes 1-to-many Pub/Sub by pairing a durable `[sb].[Subscriptions]` registry with independent per-subscriber 1-to-1 dialog pools and issuing a single SQL Server 2012+ **multi-handle multicast `SEND ON CONVERSATION (@h1, @h2, @hN)`**, storing the payload once while isolating each subscriber in its own queue (Section 7.2, [ADR-007](adr/ADR-007.md)).
5. **Strict Platform Support Boundaries:** Native Service Broker exists on **SQL Server (Windows & Linux)** (`EngineEdition` `2`, `3`, `4`) and **Azure SQL Managed Instance** (`EngineEdition = 8`), and does **not** exist on **Azure SQL Database (Single DB / Elastic Pool)** (`EngineEdition = 5`). Startup explicitly validates `SERVERPROPERTY('EngineEdition')` and `is_broker_enabled = 1` and fails fast rather than degrading to table queues (Section 8.1, [00 - Overview](00-project-overview.md#52-platform-support-boundaries-database-engines)).

### 1.2 Capability Responsibility Matrix

The table below explicitly distinguishes native SQL Server capabilities from features implemented in .NET by ServiceBroker.NET:

| Capability | Native Service Broker | ServiceBroker.NET (.NET Layer) |
| :--- | :--- | :--- |
| **Durable FIFO Queues** | Native (`CREATE QUEUE`, internal hidden queue table managed by SQL engine) | Wraps with typed receive endpoints |
| **Exactly-Once-In-Order (EOIO) Transport** | Native per dialog/conversation group | Leverages via `PartitionKey` -> dialog slot |
| **Transactional SEND / RECEIVE** | Native (enlists automatically in local SQL transaction) | Exposes active `SqlTransaction` & savepoint isolation |
| **Multicast Fan-Out Storage Optimization** | Native (`SEND ON CONVERSATION (@h1, @h2, @hN)`) | Resolves subscribers from `[sb].[Subscriptions]` and invokes multicast `SEND` |
| **Long-Wait Dequeue (No Polling)** | Native (`WAITFOR (RECEIVE), TIMEOUT`) | Manages concurrent worker loops & cancellation |
| **Delayed Scheduling / Timers** | Native (`BEGIN CONVERSATION TIMER` -> `DialogTimer` msg) | Pairs timer dialog with `[sb].[DelayedRetryState]` payload lookup |
| **Poison Message Safety Net** | Native (`POISON_MESSAGE_HANDLING`; `OFF` by default on endpoint queues, `ON` on DLQ/system queues) | Proactive retry/DLQ routing (`PoisonMessageGuard` + savepoint quarantine) + disabled-queue detection |
| **Message Type Routing & Schemas** | Native `MESSAGE TYPE` & immutable `CONTRACT` | Fixed v1 transport contract; logical URN message types inside UTF-8 JSON envelope |
| **Publish/Subscribe Topics** | Not native | `[sb].[Subscriptions]` registry + multicast `SEND` |
| **Dead-Letter Queues** | Not native | Dedicated native Service Broker DLQ `SERVICE` + `QUEUE` per endpoint |
| **Request/Response Correlation** | Native bidirectional dialogs | Per-request dialog + per-instance reply queue + `TaskCompletionSource` map |
| **Retry Policies & Backoff** | Not native (only network transmission retries in `sys.transmission_queue`) | Immediate savepoint retries + `DialogTimer` delayed retries |

---

## 2. Database Object Naming Conventions

All framework-owned SQL Server objects live in a configurable schema (default **`sb`**) and follow strict, deterministic, identifier-validated naming rules.

### 2.1 Identifier Validation Rules
- `SchemaName`: `^[a-zA-Z_][a-zA-Z0-9_]{0,63}$` (default: `sb`).
- `EndpointName` / `ApplicationName`: `^[a-z0-9][a-z0-9\-_]{0,63}$` (lowercase alphanumeric, hyphen, underscore; normalized to safe SQL identifiers where needed by replacing `-` with `_` in queue names while preserving exact URI form in Service names).

### 2.2 Object Naming Matrix

| Object Kind | Naming Pattern | Example (`endpoint = "orders"`, `app = "checkout"`) |
| :--- | :--- | :--- |
| **Schema** | `[{schema}]` | `[sb]` |
| **Message Type (Envelope)** | `//servicebroker.net/v1/messages/envelope` | `//servicebroker.net/v1/messages/envelope` |
| **Message Type (DLQ)** | `//servicebroker.net/v1/messages/dlq` | `//servicebroker.net/v1/messages/dlq` |
| **Message Type (Control)** | `//servicebroker.net/v1/messages/control` | `//servicebroker.net/v1/messages/control` |
| **Contract (Messaging)** | `//servicebroker.net/v1/contracts/messaging` | `//servicebroker.net/v1/contracts/messaging` |
| **Contract (DLQ)** | `//servicebroker.net/v1/contracts/dlq` | `//servicebroker.net/v1/contracts/dlq` |
| **Contract (Retry Timer)** | `//servicebroker.net/v1/contracts/retry` | `//servicebroker.net/v1/contracts/retry` |
| **Endpoint Queue** | `[{schema}].[q_{safeEndpoint}]` | `[sb].[q_orders]` |
| **Endpoint Service** | `//servicebroker.net/services/{endpoint}` | `//servicebroker.net/services/orders` |
| **DLQ Queue** | `[{schema}].[q_{safeEndpoint}_dlq]` | `[sb].[q_orders_dlq]` |
| **DLQ Service** | `//servicebroker.net/services/{endpoint}/dlq` | `//servicebroker.net/services/orders/dlq` |
| **Bus Initiator Queue** | `[{schema}].[q_{safeService}_bus]` | `[sb].[q_broker_bus]` |
| **Bus Initiator Service** | `//servicebroker.net/services/{service}/bus` | `//servicebroker.net/services/broker/bus` |
| **Reply Queue (per service replica)** | `[{schema}].[q_reply_{instanceId}]` | `[sb].[q_reply_a1b2c3d4e5f6]` |
| **Reply Service (per service replica)** | `//servicebroker.net/services/{service}/reply/{instanceId}` | `//servicebroker.net/services/broker/reply/a1b2c3d4e5f6` |
| **Delayed Retry Queue** | `[{schema}].[q_retry]` | `[sb].[q_retry]` |
| **Delayed Retry Service** | `//servicebroker.net/services/system/retry` | `//servicebroker.net/services/system/retry` |
| **Temporary Endpoint Queue / Service** | `[{schema}].[q_tmp_{safeSlug}]` / `//servicebroker.net/services/tmp-{slug}` | `[sb].[q_tmp_cache_sync_a1b2c3d4e5f6]` (optional `_dlq` pair when `EnableDeadLetterQueue = true`) |
| **Metadata Tables** | `[{schema}].[SchemaVersions]`, `[Subscriptions]`, `[DialogPool]`, `[DelayedRetryState]`, `[ScheduledMessages]`, `[TemporaryEndpoints]` | `[sb].[TemporaryEndpoints]` |

> **Note on Service Broker Service Names:** Service Broker service names are database-wide (not schema-scoped) and case-sensitive byte-for-byte in routing (`BINARY` comparison). All ServiceBroker.NET service names are strictly lowercase URI strings. When multiple isolated environments share one database (not recommended, but possible), an optional `ServicePrefix` (default `//servicebroker.net`) prevents collisions.

---

## 3. Message Type & Contract Strategy

Because SQL Server Service Broker **does not support `ALTER CONTRACT`**, defining a separate SQL `MESSAGE TYPE` for every C# message class would require dropping and recreating contracts and services every time a developer adds a new event or command—causing downtime and breaking open conversations.

Therefore, ServiceBroker.NET defines **three stable, versioned transport message types** with `VALIDATION = NONE` (UTF-8 JSON payloads stored as `varbinary(max)`):

```sql
-- Message Types (idempotent)
IF NOT EXISTS (SELECT 1 FROM sys.service_message_types WHERE name = N'//servicebroker.net/v1/messages/envelope')
    CREATE MESSAGE TYPE [//servicebroker.net/v1/messages/envelope] VALIDATION = NONE;

IF NOT EXISTS (SELECT 1 FROM sys.service_message_types WHERE name = N'//servicebroker.net/v1/messages/dlq')
    CREATE MESSAGE TYPE [//servicebroker.net/v1/messages/dlq] VALIDATION = NONE;

IF NOT EXISTS (SELECT 1 FROM sys.service_message_types WHERE name = N'//servicebroker.net/v1/messages/control')
    CREATE MESSAGE TYPE [//servicebroker.net/v1/messages/control] VALIDATION = NONE;

-- Contracts (idempotent)
IF NOT EXISTS (SELECT 1 FROM sys.service_contracts WHERE name = N'//servicebroker.net/v1/contracts/messaging')
    CREATE CONTRACT [//servicebroker.net/v1/contracts/messaging] (
        [//servicebroker.net/v1/messages/envelope] SENT BY ANY,
        [//servicebroker.net/v1/messages/control]  SENT BY ANY
    );

IF NOT EXISTS (SELECT 1 FROM sys.service_contracts WHERE name = N'//servicebroker.net/v1/contracts/dlq')
    CREATE CONTRACT [//servicebroker.net/v1/contracts/dlq] (
        [//servicebroker.net/v1/messages/dlq] SENT BY INITIATOR
    );

IF NOT EXISTS (SELECT 1 FROM sys.service_contracts WHERE name = N'//servicebroker.net/v1/contracts/retry')
    CREATE CONTRACT [//servicebroker.net/v1/contracts/retry] (
        [//servicebroker.net/v1/messages/control] SENT BY INITIATOR
    );
```

Logical message types (`urn:message:orders:order-submitted:v1`) live inside the JSON `MessageEnvelope` (see [05 - Message Protocol](05-message-protocol.md)).

---

## 4. Queue & Service Strategy

### 4.1 Queue Creation Defaults

```sql
CREATE QUEUE [sb].[q_orders]
WITH
    STATUS = ON,
    RETENTION = OFF,
    POISON_MESSAGE_HANDLING (STATUS = OFF);

CREATE SERVICE [//servicebroker.net/services/orders]
ON QUEUE [sb].[q_orders]
(
    [//servicebroker.net/v1/contracts/messaging]
);

CREATE QUEUE [sb].[q_orders_dlq]
WITH
    STATUS = ON,
    RETENTION = OFF,
    POISON_MESSAGE_HANDLING (STATUS = ON);

CREATE SERVICE [//servicebroker.net/services/orders/dlq]
ON QUEUE [sb].[q_orders_dlq]
(
    [//servicebroker.net/v1/contracts/dlq]
);
```

**Design Rationale:**
- **`RETENTION = OFF` (Default):** Per official Microsoft guidance, `RETENTION = ON` retains every sent/received message in the queue until the conversation ends, significantly degrading performance and bloating storage—especially on pooled long-lived dialogs. Users requiring auditing should use an explicit audit consumer or application audit table.
- **`ACTIVATION` Omitted:** Internal T-SQL activation is NOT configured; external .NET `IHostedService` workers execute `WAITFOR (RECEIVE)` (see [ADR-010](adr/ADR-010.md)).
- **`POISON_MESSAGE_HANDLING` Defaults:** Endpoint queues default to `STATUS = OFF` (`EnableNativePoisonMessageHandling = false`, opt-in to `true`) so multi-replica and high-concurrency deployments do not aggregate rollbacks into an unintended queue-wide shutdown. Dead-letter queues (`q_*_dlq`) and system queues retain `STATUS = ON` as an emergency circuit breaker against catastrophic crash loops. Existing queues are reconciled idempotently via `ALTER QUEUE ... WITH POISON_MESSAGE_HANDLING (STATUS = ...)` without altering queue `STATUS`.
- **Bus Initiator Service (`q_{service}_bus`):** Every `ServiceBroker.Net.Service` cluster/instance sending or publishing messages MUST have an initiator service/queue so SQL Server can deliver `EndDialog` and `Error` system messages back to the initiator. A lightweight background initiator-cleaner loop inside `ServiceBroker.Net.Service` drains `q_{service}_bus` to complete `END CONVERSATION` handshakes and log dialog errors!

---

## 5. Conversation Lifecycle & Dialog Pooling

### 5.1 Avoiding the Fire-and-Forget Anti-Pattern

In Service Broker, calling `BEGIN DIALOG` -> `SEND` -> immediate `END CONVERSATION` on the initiator is a well-documented anti-pattern:
- It creates 2 `sys.conversation_endpoints` rows per message (retained ~30 minutes in `CD` state).
- It doubles queue traffic (every message also generates an `EndDialog` message on target and another handshake back to initiator).
- If the target or initiator fails to process `EndDialog`, endpoints leak permanently in `DI` state, bloating `tempdb` and catalog tables.

### 5.2 Pooled Dialog Recycling (Send & Publish)

ServiceBroker.NET uses **Pooled Dialog Recycling** (modeled after Remus Rusanu's recommended Service Broker architecture) stored in `[sb].[DialogPool]`:

```sql
CREATE TABLE [sb].[DialogPool] (
    [InitiatorService]   NVARCHAR(256)    NOT NULL,
    [TargetService]      NVARCHAR(256)    NOT NULL,
    [SlotIndex]          INT              NOT NULL,
    [ConversationHandle] UNIQUEIDENTIFIER NOT NULL,
    [CreatedAtUtc]       DATETIME2(3)     NOT NULL,
    [ExpiresAtUtc]       DATETIME2(3)     NOT NULL,
    [MessageCount]       BIGINT           NOT NULL DEFAULT (0),
    [State]              TINYINT          NOT NULL DEFAULT (1), -- 1 = Active, 2 = Retiring
    CONSTRAINT [PK_sb_DialogPool] PRIMARY KEY CLUSTERED ([InitiatorService], [TargetService], [SlotIndex])
);
```

#### Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> SO: BEGIN DIALOG CONVERSATION
    SO --> CO: First SEND ON CONVERSATION
    CO --> CO: Reuse handle for subsequent SENDs (within MaxAge & MaxMessages)
    CO --> Retiring: Age >= MaxDialogAge OR Count >= MaxMessages
    Retiring --> DO: Initiator calls END CONVERSATION @oldHandle
    note right of Retiring: New replacement dialog immediately created in SlotIndex
    DO --> CD: Target receives EndDialog & calls END CONVERSATION
    CO --> ER: Network / Contract / Target Error
    ER --> CD: Initiator receives Error msg, invalidates slot & calls END CONVERSATION
    CD --> [*]: SQL Server auto-purges after security retention (~30 min)
```

#### Operational Rules:
1. **Default Pool Size:** `DialogPoolSize = 16` slots per `(InitiatorService, TargetService)` pair (configurable per endpoint, range `1..256`).
2. **Slot Selection:**
   - **Unordered messages (`PartitionKey == null`):** Round-robin or thread-local random slot `0 .. PoolSize - 1` so concurrent workers spread evenly across conversation groups.
   - **Ordered messages (`PartitionKey != null`):** Deterministic stable hash (`XxHash32(PartitionKey) % PoolSize`, note: never `string.GetHashCode()` which is randomized per process!).
3. **Graceful Rotation (Recycling):**
   - Default thresholds: `MaxDialogAge = 1 hour`, `MaxMessagesPerDialog = 10,000`.
   - When a slot reaches rotation threshold, the manager atomically starts a **new** dialog for that `SlotIndex` (updating `[sb].[DialogPool]`), and sends a `//servicebroker.net/v1/messages/control` (`retire`) message or directly calls standard **`END CONVERSATION @oldHandle`** (WITHOUT `WITH CLEANUP`).
   - Note on ordering during rotation with `PartitionKey`: Because SQL Server delivers `EndDialog` on `@oldHandle` after all messages sent on `@oldHandle`, rotating a partitioned slot sends a retirement boundary; strict ordering across rotation boundaries is documented as an edge case in [07 - Transaction and Delivery Semantics](07-transactions.md) (recommended: use long `MaxDialogAge` for strict partitions or wait for `EndDialog` ack on strict-order endpoints).
4. **Two-Way Handling of `EndDialog` & `Error` System Messages (Zero Leaks):**
   - **Target Queue (`[sb].[q_{endpoint}]`):**
     - Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/EndDialog` executes `END CONVERSATION @handle;` and commits, causing SQL Server to send the closure acknowledgement back to the initiator's bus queue and transition both endpoints cleanly to `CD` (`CLOSED`).
     - Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/Error` parses `<Code>` and `<Description>` safely (`DtdProcessing.Prohibit`), logs a structured error (`EventId 3002`), executes `END CONVERSATION @handle;`, and commits.
   - **Initiator Bus Queue (`[sb].[q_{service}_bus]`):**
     - A dedicated lightweight background cleaner loop inside `ServiceBroker.Net.Service` drains `[sb].[q_{service}_bus]` using `WAITFOR (RECEIVE)`.
     - Receiving `EndDialog` (e.g., if a target service closed a dialog early) invalidates that handle in `DialogPoolManager` / `[sb].[DialogPool]`, executes `END CONVERSATION @handle;`, and commits.
     - Receiving `Error` (e.g., `-8490` remote service not found, `-8494` dialog lifetime exceeded, contract violation) parses the XML error, logs `EventId 3002`, increments `servicebroker.dialog.errors`, invalidates the broken slot in `DialogPoolManager` / `[sb].[DialogPool]`, executes `END CONVERSATION @handle;`, and commits.
   - **Producer Send-Time Recovery:** If a producer calls `SEND ON CONVERSATION (@handle)` against a cached dialog that transitioned to `ER`/`DI`/`DO`/`CD` before the initiator cleaner invalidated it (SQL errors `8426`, `8429`, `8462`), the transport catches the error, replaces the slot autonomously, and retries `SEND` seamlessly.
5. **Strict Prohibition:** `END CONVERSATION @handle WITH CLEANUP` MUST NEVER appear in automated messaging runtime code paths (`Service` workers/transport, `Client`, `Abstractions`). It is allowed strictly behind the explicitly double-confirmed, opt-in administrative Management API / WebUI endpoint (`POST /api/v1/admin/cleanup-dialogs`, `ADR-012`).
6. **`'CURRENT DATABASE'` Isolation & Startup Cross-DB Cleanup:** All local `BEGIN DIALOG` calls (`DialogPoolManager`, `RequestReplyCoordinator`, `TSqlInitiatorCleanerWorker`, and T-SQL bridge procedures) bind explicitly to `'CURRENT DATABASE'` unless `EndpointRoutingOptions.RemoteBrokerInstanceGuid` is configured, and verify target existence/accessibility in the same SQL batch via `sys.services` **or** `HAS_PERMS_BY_NAME(..., 'SERVICE', 'SEND')` (throwing `EndpointNotFoundException` if neither holds, so least-privilege logins without `VIEW DEFINITION` work with `GRANT SEND ON SERVICE` alone). Because `'CURRENT DATABASE'` populates `sys.conversation_endpoints.far_broker_instance` immediately on `BEGIN DIALOG`, startup cleanup (`DialogPoolManager.PurgeCrossDatabaseDialogsAsync`, serialized via exclusive transaction-scoped `sp_getapplock`) simply removes non-remote pooled rows in `[sb].[DialogPool]` and `[sb].[TSqlDialogPool]` whose `far_broker_instance` is `NULL`, empty, unparseable, or different from the current database's `service_broker_guid`—with zero dependency on `sys.services` or `sys.transmission_queue`—closes handles with standard `END CONVERSATION`, and logs `EventId 1031`.

### 5.3 Temporary / Per-Instance Fan-Out Endpoints & 6-Step Zero-`WITH CLEANUP` Teardown

Schema v3 (`TopologyModel.CurrentSchemaVersion = 3`, `LibraryVersion = "2.2.0"`) adds the 6th framework metadata table `[sb].[TemporaryEndpoints]` to track ephemeral per-instance fan-out endpoints and their disconnect leases without mutating durable `BrokerEngine._currentModel`:

```sql
CREATE TABLE [sb].[TemporaryEndpoints] (
    [EndpointName]          NVARCHAR(128) NOT NULL,
    [QueueName]             NVARCHAR(128) NOT NULL,
    [ServiceName]           NVARCHAR(256) NOT NULL,
    [DeadLetterQueueName]   NVARCHAR(128) NULL,
    [DeadLetterServiceName] NVARCHAR(256) NULL,
    [OwnerInstanceId]       NVARCHAR(128) NOT NULL,
    [OwnerPrincipalId]      NVARCHAR(256) NULL,
    [ApplicationName]       NVARCHAR(128) NOT NULL,
    [OrphanTtlSeconds]      INT           NOT NULL,
    [State]                 TINYINT       NOT NULL DEFAULT (0), -- 0 = Active, 1 = Draining
    [CreatedAtUtc]          DATETIME2(3)  NOT NULL,
    [LastHeartbeatUtc]      DATETIME2(3)  NOT NULL,
    [ExpiresAtUtc]          DATETIME2(3)  NOT NULL,
    CONSTRAINT [PK_sb_TemporaryEndpoints] PRIMARY KEY CLUSTERED ([EndpointName])
);

CREATE NONCLUSTERED INDEX [IX_sb_TemporaryEndpoints_State_ExpiresAtUtc]
ON [sb].[TemporaryEndpoints] ([State], [ExpiresAtUtc] ASC)
INCLUDE ([EndpointName], [QueueName], [ServiceName], [DeadLetterQueueName], [DeadLetterServiceName], [OwnerInstanceId]);
```

Capacity limits (`SqlServerTransportOptions.MaxTemporaryEndpoints`, default `256`, range `1..4096`) are enforced atomically in `SqlTemporaryEndpointStore.RegisterOrRenewAsync` via `sp_getapplock` (`ServiceBroker.Net:TempEndpoints:{schemaName}`), counting both `Active` (`0`) and `Draining` (`1`) rows while allowing same-owner re-registration idempotently.

Both graceful `UnregisterEndpoint` RPCs and `TemporaryEndpointReaperWorker` sweeps execute the same idempotent **6-step teardown & deferred retry protocol** (**zero `WITH CLEANUP`**):

1. **Mark `Draining` & Evict Cache:** Update `[sb].[TemporaryEndpoints].[State] = 1` (`Draining`) and remove the endpoint from `TemporaryEndpointManager`'s in-memory cache.
2. **Remove Subscriptions:** Delete all `[sb].[Subscriptions]` rows for the temporary `ServiceName` via `ISubscriptionRegistry.DeleteSubscriptionsForServiceAsync(...)` and immediately invalidate the local subscription cache.
3. **Retire Pooled Dialogs:** Call `IDialogPool.RetireTargetServiceAsync(...)` for the primary temporary service (and paired DLQ service, if enabled), evicting pool slots, deleting matching `[sb].[DialogPool]` rows, and ending each handle with standard `END CONVERSATION @handle;`.
4. **Drain & End Conversations:** Drain queued messages from the temporary queue(s) in bounded non-blocking batches (`RECEIVE TOP (100)`, up to 20 batches, `waitTimeoutMs = 0`) plus best-effort `sys.conversation_endpoints` lookup, closing every distinct handle with standard `END CONVERSATION @handle;` (**never `WITH CLEANUP`**).
5. **Lock-Timeout-Bounded Drop:** Execute `SET LOCK_TIMEOUT 3000;` followed by `IF EXISTS ... DROP SERVICE` (before `DROP QUEUE`) for the primary and optional DLQ objects so contention with a closing `WAITFOR (RECEIVE)` fails fast rather than blocking.
6. **Delete Row or Defer Retry:** On successful drop, `DELETE FROM [sb].[TemporaryEndpoints]` and record `servicebroker.temporary_endpoints.removed` (`unregistered` or `reaped`). If Step 5 hits lock contention or an in-use SQL error, leave the row in `State = Draining (1)`, record `servicebroker.temporary_endpoints.reap_deferred`, log `EventId 7003`, and let `TemporaryEndpointReaperWorker` retry on subsequent ticks.

---

## 6. Conversation Group Strategy & Concurrency Partitioning

### 6.1 The Conversation Group Serialization Reality
- Every Service Broker dialog automatically belongs to a `conversation_group_id`.
- When a worker executes `WAITFOR (RECEIVE TOP(@batchSize) conversation_group_id, conversation_handle, message_sequence_number, message_type_name, message_body FROM [sb].[q_orders])`, SQL Server **automatically selects the highest-priority available conversation group with unlocked messages, acquires an exclusive (`X`) lock on that entire conversation group for the duration of the transaction, and returns up to `@batchSize` messages from that single conversation group only** (in `message_sequence_number` order).
- **Critical Consequence:** Any two messages belonging to the same `conversation_group_id` (whether on the same dialog or on distinct dialogs explicitly linked with `WITH RELATED_CONVERSATION_GROUP`) **cannot be processed concurrently**—the second worker skips the locked group or blocks waiting on `WAITFOR` until the first transaction commits!

### 6.2 How Conversation Groups Are Partitioned for Concurrent `RECEIVE`
ServiceBroker.NET explicitly partitions conversation groups by creating `N = DialogPoolSize` **independent dialogs without `RELATED_CONVERSATION_GROUP`** for each `(InitiatorService, TargetService)` pair, so SQL Server automatically assigns **`N` distinct `conversation_group_id`s**:

| Workload Pattern | Partitioning Mechanism | Conversation Groups Used | Concurrency & Ordering Result |
| :--- | :--- | :--- | :--- |
| **Unordered High-Throughput** (`PartitionKey == null`) | Round-robin / thread-local random slot `0 .. DialogPoolSize - 1` | All `N` independent conversation groups | Up to `N` concurrent `RECEIVE` workers (across 1 or `K` instances) process in parallel with **zero lock serialization**. |
| **Ordered Key Partitioning** (`PartitionKey != null`) | Deterministic `XxHash32(PartitionKey) % DialogPoolSize` | 1 dedicated conversation group per hash shard | All messages with the same `PartitionKey` serialize strictly in FIFO order; distinct keys hash to different conversation groups and process concurrently! |
| **Request / Response** | Dedicated one-shot dialog per request | 1 unique conversation group per in-flight request | Maximum parallelism; zero head-of-line blocking between concurrent RPC calls. |
| **Explicit Group Affinity** (Phase 12 opt-in) | Optional `RelatedConversationGroupId` | Caller-specified shared group | Opt-in serialization across distinct dialogs when domain workflows require cross-dialog locking. |

- **Sizing Rule of Thumb:** To prevent worker starvation (idle workers waiting for unlocked conversation groups), configure `DialogPoolSize >= 2 * TotalConcurrentWorkersAcrossAllInstances` (default `16`, configurable up to `256`).

---

## 7. Pattern-to-Service-Broker Mapping (With T-SQL Examples)

### 7.1 Point-to-Point Send

```sql
-- Acquire or reuse @handle from DialogPool for SlotIndex
-- Inside ServiceBroker.Net.Service active transaction (Send, Batch, or Consume-and-Forward ACK):
SEND ON CONVERSATION (@handle)
    MESSAGE TYPE [//servicebroker.net/v1/messages/envelope]
    (@envelopeUtf8Bytes);
```

### 7.2 Realizing 1-to-Many Publish/Subscribe Over Strictly 1-to-1 Dialogs

SQL Server Service Broker dialogs are **strictly 1-to-1** (`FROM SERVICE` -> single `TO SERVICE`); there is no native topic or broadcast object. ServiceBroker.NET builds reliable 1-to-many Pub/Sub fan-out by combining a durable subscription table with independent per-subscriber 1-to-1 dialog pools and SQL Server 2012+ **multi-handle multicast `SEND`**:

```mermaid
flowchart LR
    Pub["ServiceBroker.Net.Service Publisher<br/>(//servicebroker.net/services/broker/bus)"]
    SubTbl["[sb].[Subscriptions]<br/>(OrderSubmitted -> billing, shipping, analytics)"]

    Pub -. "1. Resolve subscribers<br/>(cached)" .-> SubTbl

    subgraph FanOut["2. Single Multicast SEND ON CONVERSATION (@h_bill, @h_ship, @h_ana)<br/>(Payload stored ONCE in SQL Server; fanned out over 3 independent 1-to-1 dialogs)"]
        D1["1-to-1 Dialog @h_bill<br/>(Slot k -> billing)"]
        D2["1-to-1 Dialog @h_ship<br/>(Slot k -> shipping)"]
        D3["1-to-1 Dialog @h_ana<br/>(Slot k -> analytics)"]
    end

    Pub --> D1 & D2 & D3
    D1 --> Q1["[sb].[q_billing]<br/>(Independent Consumer &amp; DLQ)"]
    D2 --> Q2["[sb].[q_shipping]<br/>(Independent Consumer &amp; DLQ)"]
    D3 --> Q3["[sb].[q_analytics]<br/>(Independent Consumer &amp; DLQ)"]
```

1. **Subscription Registry (`[sb].[Subscriptions]`):** Each subscriber endpoint idempotently registers its logical `MessageType` URNs on startup:
```sql
CREATE TABLE [sb].[Subscriptions] (
    [MessageType]       NVARCHAR(256) NOT NULL,
    [SubscriberService] NVARCHAR(256) NOT NULL,
    [EndpointName]      NVARCHAR(128) NOT NULL,
    [RegisteredAtUtc]   DATETIME2(3)  NOT NULL,
    [LastSeenAtUtc]     DATETIME2(3)  NOT NULL,
    CONSTRAINT [PK_sb_Subscriptions] PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService])
);
```
2. **Per-Subscriber 1-to-1 Dialog Resolution:** For each unique subscribed service (deduplicated across polymorphic `messageTypes`), resolve one active 1-to-1 pooled dialog handle (`@h0` through `@hK`), applying `PartitionKey` consistently across each subscriber's pool so ordered events maintain per-key FIFO order independently at every subscriber.
3. **Single Native Multicast `SEND` (SQL Server 2012+):**
```sql
SEND ON CONVERSATION (@h0, @h1, @h2)
    MESSAGE TYPE [//servicebroker.net/v1/messages/envelope]
    (@envelopeUtf8Bytes);
```
- **Subscriber Fault Isolation:** Because each subscriber receives its message on an independent 1-to-1 dialog into its own queue, a slow, paused, or disabled subscriber queue (`analytics`) never blocks message consumption on healthy subscribers (`billing`, `shipping`).
- **Chunking:** If there are more than `MaxMulticastBatchSize` (default `64`) subscribers, split into sequential multicast `SEND` batches within the same transaction.
- **Atomic Multicast Broken-Handle Recovery:** Because multicast `SEND` fails atomically if *any* listed handle is in `ER`/`DI`/`DO` state (SQL errors `8426` / `8429` / `8462`), the transport catches dialog-state errors, probes/refreshes only the invalid 1-to-1 handle(s) in `[sb].[DialogPool]`, and retries the multicast `SEND` transparently.
- **Safe Unsubscription Policy:** Removing a consumer during a rolling deployment or disconnecting a `Client` does **not** automatically delete rows from `[sb].[Subscriptions]` (preventing dropped events while older/newer replicas overlap); retiring an obsolete subscription permanently is an explicit Management API / WebUI operation (`DELETE /api/v1/subscriptions/...`, `ADR-012`).
- **Missing Subscribers & Alternate Routing:** Subscribers whose local service is missing/inaccessible are skipped (preserving their `[sb].[Subscriptions]` row, remembered in memory and re-checked in a single batched `GetExistingServiceUrisAsync` query on the caller's transaction so returning subscribers receive the very next event with zero TTL lag). When **all** matching subscribers are missing, `MulticastPublishEndpoint` routes the event to the configured `AlternateEndpoint` (direct and planned settlement paths, respecting `MaxAlternateRoutingHops` and skipping `Fault<T>` events cleanly with `EventId 1016` if the alternate endpoint is missing). Note that `[sb].[sp_Publish]` has no `AlternateEndpoint` concept and simply returns `@MatchedSubscribers = 0` when all matched subscribers are missing.

### 7.3 Request/Response

1. **Requesting `ServiceBroker.Net.Service` Replica** opens a dedicated one-shot dialog from its replica reply service to the target service with `LIFETIME = @timeoutSeconds`:
```sql
DECLARE @handle UNIQUEIDENTIFIER;
BEGIN DIALOG CONVERSATION @handle
    FROM SERVICE [//servicebroker.net/services/broker/reply/a1b2c3d4e5f6]
    TO SERVICE   N'//servicebroker.net/services/inventory'
    ON CONTRACT  [//servicebroker.net/v1/contracts/messaging]
    WITH ENCRYPTION = OFF, -- or ON if configured
         LIFETIME = @timeoutSeconds;

SEND ON CONVERSATION (@handle)
    MESSAGE TYPE [//servicebroker.net/v1/messages/envelope]
    (@requestEnvelopeBytes);

SELECT @handle;
```
2. **Requester** registers `@handle` in an in-memory `ConcurrentDictionary<Guid, TaskCompletionSource<RawMessage>>`.
3. **Responder** receives the request on `[sb].[q_inventory]`, calls `context.RespondAsync(response)`:
```sql
-- Inside responder's receive transaction:
SEND ON CONVERSATION (@requestConversationHandle)
    MESSAGE TYPE [//servicebroker.net/v1/messages/envelope]
    (@responseEnvelopeBytes);

END CONVERSATION @requestConversationHandle;
```
4. **Requester's Reply Worker** receives the response on `[sb].[q_reply_a1b2c3d4e5f6]` (followed by `EndDialog`), completes the `TaskCompletionSource` for `@handle`, and executes `END CONVERSATION @handle;` to close the dialog cleanly.
5. **Timeout:** If the timeout expires before a response arrives, the requester executes `END CONVERSATION @handle;` (standard graceful end) and throws `RequestTimeoutException`.

### 7.4 Receiving Messages (Worker Loop)

```sql
WAITFOR (
    RECEIVE TOP (@batchSize)
        [conversation_group_id],
        [conversation_handle],
        [message_sequence_number],
        [message_type_name],
        [message_body],
        [service_name],
        [service_contract_name],
        [queuing_order]
    FROM [sb].[q_orders]
), TIMEOUT @waitTimeoutMs;
```

### 7.5 Delayed Retry Scheduling (`BEGIN CONVERSATION TIMER`)

```sql
CREATE TABLE [sb].[DelayedRetryState] (
    [ConversationHandle] UNIQUEIDENTIFIER NOT NULL,
    [TargetService]      NVARCHAR(256)    NOT NULL,
    [PartitionKey]       NVARCHAR(256)    NULL,
    [EnvelopeBody]       VARBINARY(MAX)   NOT NULL,
    [ScheduledAtUtc]     DATETIME2(3)     NOT NULL,
    [DueAtUtc]           DATETIME2(3)     NOT NULL,
    [AttemptNumber]      INT              NOT NULL,
    CONSTRAINT [PK_sb_DelayedRetryState] PRIMARY KEY CLUSTERED ([ConversationHandle])
);
```

Scheduling a delayed retry inside the active receive transaction (after rolling back the consumer savepoint):
```sql
DECLARE @timerHandle UNIQUEIDENTIFIER;
BEGIN DIALOG CONVERSATION @timerHandle
    FROM SERVICE [//servicebroker.net/services/system/retry]
    TO SERVICE   N'//servicebroker.net/services/system/retry', 'CURRENT DATABASE'
    ON CONTRACT  [//servicebroker.net/v1/contracts/retry]
    WITH ENCRYPTION = OFF;

INSERT INTO [sb].[DelayedRetryState]
    ([ConversationHandle], [TargetService], [PartitionKey], [EnvelopeBody], [ScheduledAtUtc], [DueAtUtc], [AttemptNumber])
VALUES
    (@timerHandle, @targetService, @partitionKey, @updatedEnvelopeBytes, SYSUTCDATETIME(), DATEADD(SECOND, @delaySeconds, SYSUTCDATETIME()), @attemptNumber);

BEGIN CONVERSATION TIMER (@timerHandle) TIMEOUT = @delaySeconds;
```

When `@delaySeconds` elapses, SQL Server natively delivers `http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer` to `[sb].[q_retry]`. The retry worker wakes from `WAITFOR (RECEIVE)` with zero polling, reads and deletes the row from `[sb].[DelayedRetryState]` by `conversation_handle`, `SEND`s `@EnvelopeBody` back to `@TargetService` (preserving `PartitionKey`), ends `@timerHandle`, and commits!

### 7.6 Dead-Letter Routing

Inside the active receive transaction (after rolling back the consumer savepoint):
```sql
SEND ON CONVERSATION (@dlqDialogHandle)
    MESSAGE TYPE [//servicebroker.net/v1/messages/dlq]
    (@dlqEnvelopeBytes);
```

---

## 8. Provisioning Strategy & Concurrency Safety

### 8.1 Startup Provisioning & Platform Boundary Flow
1. Execute platform & broker readiness probe:
   ```sql
   SELECT
       CAST(SERVERPROPERTY('EngineEdition') AS INT) AS EngineEdition,
       d.is_broker_enabled,
       d.service_broker_guid,
       d.name AS DatabaseName
   FROM sys.databases AS d
   WHERE d.database_id = DB_ID();
   ```
   - If `EngineEdition NOT IN (2, 3, 4, 8)` (for example, `5` = Azure SQL Database Single DB/Elastic Pool, `6`/`11` = Synapse/Fabric, `9` = SQL Edge): fail fast immediately with `ServiceBrokerUnsupportedEngineException`.
   - If `EngineEdition = 4` (SQL Server Express / LocalDB): proceed and log an informational diagnostic noting single-database/dev scope.
   - If `is_broker_enabled = 0`: throw `ServiceBrokerNotEnabledException` with exact remediation command `ALTER DATABASE [{DatabaseName}] SET ENABLE_BROKER;`.
2. If `ProvisioningMode == None`: return immediately (note: readiness check still runs unless explicitly disabled via `SkipBrokerReadinessCheck = true`).
3. If `ProvisioningMode == ValidateOnly`: query `sys.schemas`, `sys.service_message_types`, `sys.service_contracts`, `sys.service_queues`, `sys.services`, and `sys.tables` to confirm every object in `ITopologyModel` exists and has compatible schema version. Throw `TopologyValidationException` if any mismatch is found.
4. If `ProvisioningMode == AutoCreate`:
   - Acquire an exclusive database-scoped application lock inside a transaction:
     ```sql
     EXEC @rc = sp_getapplock
         @Resource = N'ServiceBroker.Net:Provisioning',
         @LockMode = 'Exclusive',
         @LockOwner = 'Transaction',
         @LockTimeout = 30000;
     ```
   - Check `[sb].[SchemaVersions]` (creating schema `[sb]` and table if absent).
   - Execute idempotent `IF NOT EXISTS` DDL guards (`CREATE MESSAGE TYPE`, `CREATE CONTRACT`, `CREATE TABLE`, `CREATE QUEUE`, `CREATE SERVICE`) for all topology objects.
   - Record schema version in `[sb].[SchemaVersions]`.
   - Commit transaction (releasing `sp_getapplock`).

### 8.2 Database Permissions Matrix

| Role / Scenario | Minimum Required Permissions |
| :--- | :--- |
| **`ServiceBroker.Net.Client` Applications** | **NONE.** Clients connect exclusively to `ServiceBroker.Net.Service` over gRPC (`ADR-011`) and hold zero SQL Server credentials or permissions (`NFR-009`). |
| **Provisioner / DBA Deployment (`AutoCreate` or Management API script export)** | `CREATE SCHEMA` (or pre-created `[sb]` schema), `CREATE TABLE`, `CREATE MESSAGE TYPE`, `CREATE CONTRACT`, `CREATE QUEUE`, `CREATE SERVICE`, `ALTER ON SCHEMA::[sb]` (or `db_ddladmin` during deployment only). |
| **`ServiceBroker.Net.Service` Runtime Principal (`ValidateOnly` / `None`)** | **Zero DDL permissions.** `GRANT SEND ON SERVICE::[//servicebroker.net/services/{target}]` (for configured endpoints, DLQs, bus, static reply, retry, scheduler, and `tsql-initiator` services — `ProvisioningMode.None` requires only `SEND`, not `VIEW DEFINITION`, because existence checks use `HAS_PERMS_BY_NAME`), `GRANT RECEIVE ON [sb].[q_{endpoint}]`, `[sb].[q_{service}_bus]`, `[sb].[q_retry]`, `[sb].[q_scheduler]`, `[sb].[q_tsql_initiator]`, `[sb].[q_{endpoint}_dlq]` (+ `SELECT` if DLQ replay/peek enabled), `GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[Subscriptions]`, `[sb].[DialogPool]`, `[sb].[DelayedRetryState]`, `[sb].[ScheduledMessages]`, `[sb].[TemporaryEndpoints]`, `[sb].[RecurringSchedules]`, `[sb].[TSqlDialogPool]`, and `GRANT SELECT ON [sb].[SchemaVersions]`. |
| **Optional Temporary Endpoint DDL (`AllowTemporaryEndpointDdl = true`)** | Opt-in helper `TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(..., includeTemporaryEndpointDdlGrants: true)` appends minimal DDL grants (`GRANT CREATE QUEUE`, `GRANT CREATE SERVICE`, `GRANT ALTER ON SCHEMA::[sb]`, and `GRANT REFERENCES ON CONTRACT::` for the messaging and DLQ contracts). Default `includeTemporaryEndpointDdlGrants: false` keeps zero DDL permissions. |
| **`ServiceBroker.Net.Service` Request/Response Reply Endpoint** | Same as Service Runtime + `CREATE QUEUE` & `CREATE SERVICE` (if dynamic per-replica reply queues are used in `AutoCreate`) OR pre-provisioned static `ReplyEndpointName` per replica (zero DDL permissions; see [10 - Security](10-security.md) and `OQ-03`). |
| **`ValidateOnly`, HealthCheck & Monitoring WebUI Inspection** | `GRANT VIEW DEFINITION ON SCHEMA::[sb]` (and Service Broker objects) + `GRANT VIEW DATABASE STATE` (opt-in for live `sys.transmission_queue` and `sys.conversation_endpoints` diagnostics in WebUI/HealthCheck; degrades gracefully if denied). |
| **`ServiceBroker.Net.TestBench` (Non-Production Only)** | Test-environment elevated permissions on test databases (`sb_test_*`) for inside-view DMV queries, test DB seeding, and guarded fault injection (`NFR-022`). |

---

## 9. Upgrade and Migration Strategy

1. **Metadata Schema Versioning (`[sb].[SchemaVersions]`):**
   - Current schema version: **`3`** (`LibraryVersion = "2.2.0"`, `CurrentSchemaDescription = "ServiceBroker.NET v2.2 topology with temporary fan-out endpoints"`).
   ```sql
   CREATE TABLE [sb].[SchemaVersions] (
       [Version]          INT           NOT NULL PRIMARY KEY,
       [Description]      NVARCHAR(256) NOT NULL,
       [LibraryVersion]   NVARCHAR(64)  NOT NULL,
       [ServiceBrokerGuid] UNIQUEIDENTIFIER NOT NULL,
       [AppliedAtUtc]     DATETIME2(3)  NOT NULL DEFAULT (SYSUTCDATETIME())
   );
   ```
2. **Additive Contract Evolution:** Because `v1` contracts are immutable in SQL Server:
   - Minor framework upgrades (`1.x`) MUST NOT alter existing Service Broker `MESSAGE TYPE` or `CONTRACT` definitions.
   - Metadata table additions (such as new nullable columns or indexes) are applied as idempotent sequential forward migrations (`Version = 1, 2, 3`, monotonically increasing).
   - A future breaking transport protocol (`v2`) would introduce `//servicebroker.net/v2/contracts/messaging` alongside `v1` contracts on existing services via `ALTER SERVICE [//servicebroker.net/services/<endpoint>] (ADD CONTRACT [//servicebroker.net/v2/contracts/messaging])`, enabling zero-downtime rolling upgrades!
3. **Database Restore / Cloning Awareness:**
   - Restoring a SQL Server backup disables Service Broker (`is_broker_enabled = 0`).
   - Running `ALTER DATABASE [db] SET NEW_BROKER` invalidates all existing dialogs in `[sb].[DialogPool]`, `[sb].[DelayedRetryState]`, `[sb].[ScheduledMessages]`, and active lease state in `[sb].[TemporaryEndpoints]`.
   - ServiceBroker.NET stores the current `service_broker_guid` in `[sb].[SchemaVersions]` (or validates handles against `sys.conversation_endpoints`) so if a database was restored with `NEW_BROKER`, stale rows in `[sb].[DialogPool]`, `[sb].[DelayedRetryState]`, `[sb].[ScheduledMessages]`, and `[sb].[TemporaryEndpoints]` are automatically purged and re-established cleanly!

---

## 10. Unresolved Questions (Service Broker Scope)

| ID | Question | Options | Recommendation |
| :--- | :--- | :--- | :--- |
| `OQ-03` | Per-instance Reply Queue permissions in strict least-privilege environments | (A) Dynamic `CREATE QUEUE/SERVICE` per host instance vs. (B) Static pre-provisioned reply queue per instance/pod or shared reply queue with `conversation_handle` routing | **Support both**: default to dynamic per-instance reply queue in `AutoCreate` mode, and allow explicit `ReplyEndpointName` (pre-provisioned static queue/service) in `ValidateOnly`/`None` least-privilege deployments! |
| `OQ-04` | Self-dialog target `'CURRENT DATABASE'` vs. explicit broker GUID for `DelayedRetry` | Always use `'CURRENT DATABASE'` for `[//servicebroker.net/services/system/retry]` | **`'CURRENT DATABASE'`** ensures delayed retries always stay local to the database even if multiple databases share an instance. |
