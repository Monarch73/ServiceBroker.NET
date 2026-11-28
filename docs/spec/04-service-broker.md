# 04 - Service Broker Integration

**Document ID:** `SPEC-04`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Exact mapping between ServiceBroker.NET concepts and Microsoft SQL Server Service Broker primitives, object naming conventions, T-SQL contracts, lifecycle state machines, provisioning, permissions, and migrations.

---

## 1. Native Service Broker vs. Framework Layer

Service Broker is **not** an AMQP/RabbitMQ broker. It is a transactional, dialog-oriented, guaranteed-delivery messaging subsystem inside SQL Server. The table below explicitly distinguishes native SQL Server capabilities from features implemented in .NET by ServiceBroker.NET:

| Capability | Native Service Broker | ServiceBroker.NET (.NET Layer) |
| :--- | :--- | :--- |
| **Durable FIFO Queues** | Native (`CREATE QUEUE`, internal hidden queue table managed by SQL engine) | Wraps with typed receive endpoints |
| **Exactly-Once-In-Order (EOIO) Transport** | Native per dialog/conversation group | Leverages via `PartitionKey` -> dialog slot |
| **Transactional SEND / RECEIVE** | Native (enlists automatically in local SQL transaction) | Exposes active `SqlTransaction` & savepoint isolation |
| **Multicast Fan-Out Storage Optimization** | Native (`SEND ON CONVERSATION (@h1, @h2, ...)`) | Resolves subscribers from `[sb].[Subscriptions]` and invokes multicast `SEND` |
| **Long-Wait Dequeue (No Polling)** | Native (`WAITFOR (RECEIVE ...), TIMEOUT`) | Manages concurrent worker loops & cancellation |
| **Delayed Scheduling / Timers** | Native (`BEGIN CONVERSATION TIMER` -> `DialogTimer` msg) | Pairs timer dialog with `[sb].[DelayedRetryState]` payload lookup |
| **Poison Message Safety Net** | Native (`POISON_MESSAGE_HANDLING = ON`, disables queue after 5 rollbacks) | Proactive retry/DLQ routing before rollback threshold + disabled-queue detection |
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
| **Bus Initiator Queue** | `[{schema}].[q_{safeApp}_bus]` | `[sb].[q_checkout_bus]` |
| **Bus Initiator Service** | `//servicebroker.net/services/{app}/bus` | `//servicebroker.net/services/checkout/bus` |
| **Reply Queue (per instance)** | `[{schema}].[q_reply_{instanceId}]` | `[sb].[q_reply_a1b2c3d4e5f6]` |
| **Reply Service (per instance)** | `//servicebroker.net/services/{app}/reply/{instanceId}` | `//servicebroker.net/services/checkout/reply/a1b2c3d4e5f6` |
| **Delayed Retry Queue** | `[{schema}].[q_retry]` | `[sb].[q_retry]` |
| **Delayed Retry Service** | `//servicebroker.net/services/system/retry` | `//servicebroker.net/services/system/retry` |
| **Metadata Tables** | `[{schema}].[SchemaVersions]`, `[Subscriptions]`, `[DialogPool]`, `[DelayedRetryState]` | `[sb].[Subscriptions]` |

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
    POISON_MESSAGE_HANDLING (STATUS = ON);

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
- **`ACTIVATION` Omitted:** Internal T-SQL activation is NOT configured; external .NET `IHostedService` workers execute `WAITFOR (RECEIVE ...)` (see [ADR-010](adr/ADR-010.md)).
- **`POISON_MESSAGE_HANDLING (STATUS = ON)`:** Retained as an emergency circuit breaker against catastrophic crash loops (5 consecutive rollbacks disable the queue rather than burning 100% CPU forever). Application-level savepoints + DLQ prevent normal exceptions from ever hitting this threshold.
- **Bus Initiator Service (`q_{app}_bus`):** Every application that sends/publishes messages MUST have an initiator service/queue so SQL Server can deliver `EndDialog` and `Error` system messages back to the initiator. A lightweight background initiator-cleaner loop drains `q_{app}_bus` to complete `END CONVERSATION` handshakes and log dialog errors!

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
4. **Target Side Handling of `EndDialog`:**
   - When the target worker receives `message_type_name = 'http://schemas.microsoft.com/SQL/ServiceBroker/EndDialog'`, it simply executes `END CONVERSATION @handle;` and commits.
   - SQL Server sends the closure acknowledgement back to the initiator's bus queue (`[sb].[q_{app}_bus]`), transitioning both sides cleanly to `CD` (`CLOSED`).
5. **Strict Prohibition:** `END CONVERSATION @handle WITH CLEANUP` MUST NEVER appear in runtime library code.

---

## 6. Conversation Group Strategy

- Every Service Broker dialog automatically belongs to a `conversation_group_id`.
- When a worker executes `WAITFOR (RECEIVE TOP(@n) ... FROM [sb].[q_orders])`, SQL Server **automatically selects the highest-priority available conversation group with unlocked messages, locks that entire conversation group exclusively for the duration of the transaction, and returns up to `@n` messages from that single conversation group only** (in `message_sequence_number` order).
- Because each slot in `[sb].[DialogPool]` is created via a separate `BEGIN DIALOG CONVERSATION` (without `RELATED_CONVERSATION_GROUP`), each slot gets its own distinct `conversation_group_id`.
- Therefore:
  - `DialogPoolSize = 16` allows up to **16 concurrent workers** (across 1 or multiple app instances) to process messages from `[sb].[q_orders]` simultaneously with zero lock contention!
  - Messages sharing a `PartitionKey` hash to the same slot -> same dialog -> same `conversation_group_id` -> strictly serialized in FIFO order!
- **Rule of Thumb:** `DialogPoolSize` SHOULD always be `>= TotalMaxConcurrentWorkersAcrossAllInstances` for high-throughput unordered queues (e.g., `DialogPoolSize >= 2 * ConcurrencyLimit`).

---

## 7. Pattern-to-Service-Broker Mapping (With T-SQL Examples)

### 7.1 Point-to-Point Send

```sql
-- Acquire or reuse @handle from DialogPool for SlotIndex
-- Inside active transaction (application tx or transport tx):
SEND ON CONVERSATION (@handle)
    MESSAGE TYPE [//servicebroker.net/v1/messages/envelope]
    (@envelopeUtf8Bytes);
```

### 7.2 Publish/Subscribe (Multicast SEND)

1. Look up active subscriber services in `[sb].[Subscriptions]` (via local cache):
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
2. Resolve one active pooled dialog handle per unique subscriber service (`@h0, @h1, ..., @hK`).
3. Execute a **single native multicast `SEND`** (SQL Server 2012+):
```sql
SEND ON CONVERSATION (@h0, @h1, @h2)
    MESSAGE TYPE [//servicebroker.net/v1/messages/envelope]
    (@envelopeUtf8Bytes);
```
- **Chunking:** If there are more than `MaxMulticastBatchSize` (default `64`) subscribers, split into sequential multicast `SEND` batches within the same transaction.
- **Broken Handle Recovery:** Because multicast `SEND` is atomic (one errored handle fails the whole statement, e.g., SQL error `8426` / `8429` / `8462`), the transport catches dialog-state errors, probes/refreshes the invalid handle(s) in the pool, and retries the `SEND` before surfacing any error.

### 7.3 Request/Response

1. **Requester** opens a dedicated one-shot dialog from its instance reply service to the target service with `LIFETIME = @timeoutSeconds`:
```sql
DECLARE @handle UNIQUEIDENTIFIER;
BEGIN DIALOG CONVERSATION @handle
    FROM SERVICE [//servicebroker.net/services/checkout/reply/a1b2c3d4e5f6]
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

When `@delaySeconds` elapses, SQL Server natively delivers `http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer` to `[sb].[q_retry]`. The retry worker wakes from `WAITFOR (RECEIVE ...)` with zero polling, reads and deletes the row from `[sb].[DelayedRetryState]` by `conversation_handle`, `SEND`s `@EnvelopeBody` back to `@TargetService` (preserving `PartitionKey`), ends `@timerHandle`, and commits!

### 7.6 Dead-Letter Routing

Inside the active receive transaction (after rolling back the consumer savepoint):
```sql
SEND ON CONVERSATION (@dlqDialogHandle)
    MESSAGE TYPE [//servicebroker.net/v1/messages/dlq]
    (@dlqEnvelopeBytes);
```

---

## 8. Provisioning Strategy & Concurrency Safety

### 8.1 Startup Provisioning Flow
1. Check `SELECT is_broker_enabled, service_broker_guid FROM sys.databases WHERE database_id = DB_ID()`.
   - If `is_broker_enabled = 0`: throw `ServiceBrokerNotEnabledException`.
2. If `ProvisioningMode == None`: return immediately.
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
   - Execute idempotent `IF NOT EXISTS (...) CREATE ...` DDL for all message types, contracts, metadata tables, queues, and services.
   - Record schema version in `[sb].[SchemaVersions]`.
   - Commit transaction (releasing `sp_getapplock`).

### 8.2 Database Permissions Matrix

| Role / Scenario | Minimum Required Permissions |
| :--- | :--- |
| **Provisioner / DBA Deployment (`AutoCreate` or CLI script)** | `CREATE SCHEMA` (or pre-created `[sb]` schema), `CREATE TABLE`, `CREATE MESSAGE TYPE`, `CREATE CONTRACT`, `CREATE QUEUE`, `CREATE SERVICE`, `ALTER ON SCHEMA::[sb]` (or `db_ddladmin` during deployment only). |
| **Runtime Publisher / Sender (`ValidateOnly` / `None`)** | `GRANT SEND ON SERVICE::[//servicebroker.net/services/{target}]` (for each target & initiator), `GRANT RECEIVE ON [sb].[q_{app}_bus]`, `GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DialogPool]`, `GRANT SELECT ON [sb].[Subscriptions]`. |
| **Runtime Consumer (`ValidateOnly` / `None`)** | `GRANT RECEIVE ON [sb].[q_{endpoint}]`, `GRANT SEND ON SERVICE::[//servicebroker.net/services/{endpoint}/dlq]`, `GRANT SEND ON SERVICE::[//servicebroker.net/services/system/retry]`, `GRANT RECEIVE ON [sb].[q_retry]`, `GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[Subscriptions]`, `[sb].[DialogPool]`, `[sb].[DelayedRetryState]`. |
| **Runtime Request/Response Client** | Same as Publisher + `CREATE QUEUE` & `CREATE SERVICE` (if dynamic per-instance reply queues are used) OR pre-provisioned static reply queue/service per deployment slot (see [10 - Security](10-security.md) and `OQ-03`). |
| **`ValidateOnly` Catalog Inspection** | `GRANT VIEW DEFINITION` on schema `[sb]` and Service Broker objects (or `VIEW DATABASE STATE` / `VIEW DEFINITION` on database). |

---

## 9. Upgrade and Migration Strategy

1. **Metadata Schema Versioning (`[sb].[SchemaVersions]`):**
   ```sql
   CREATE TABLE [sb].[SchemaVersions] (
       [Version]          INT           NOT NULL PRIMARY KEY,
       [Description]      NVARCHAR(256) NOT NULL,
       [LibraryVersion]   NVARCHAR(64)  NOT NULL,
       [AppliedAtUtc]     DATETIME2(3)  NOT NULL DEFAULT (SYSUTCDATETIME())
   );
   ```
2. **Additive Contract Evolution:** Because `v1` contracts are immutable in SQL Server:
   - Minor framework upgrades (`1.x`) MUST NOT alter existing Service Broker `MESSAGE TYPE` or `CONTRACT` definitions.
   - Metadata table additions (e.g., new nullable columns or indexes) are applied as idempotent forward migrations (`Version = 1, 2, ...`).
   - A future breaking transport protocol (`v2`) would introduce `//servicebroker.net/v2/...` contracts alongside `v1` contracts on existing services via `ALTER SERVICE ... (ADD CONTRACT [//servicebroker.net/v2/contracts/messaging])`, enabling zero-downtime rolling upgrades!
3. **Database Restore / Cloning Awareness:**
   - Restoring a SQL Server backup disables Service Broker (`is_broker_enabled = 0`).
   - Running `ALTER DATABASE [db] SET NEW_BROKER` invalidates all existing dialogs in `[sb].[DialogPool]` and `[sb].[DelayedRetryState]`.
   - ServiceBroker.NET stores the current `service_broker_guid` in `[sb].[SchemaVersions]` (or validates handles against `sys.conversation_endpoints`) so if a database was restored with `NEW_BROKER`, stale rows in `[sb].[DialogPool]` are automatically purged and re-established cleanly!

---

## 10. Unresolved Questions (Service Broker Scope)

| ID | Question | Options | Recommendation |
| :--- | :--- | :--- | :--- |
| `OQ-03` | Per-instance Reply Queue permissions in strict least-privilege environments | (A) Dynamic `CREATE QUEUE/SERVICE` per host instance vs. (B) Static pre-provisioned reply queue per instance/pod or shared reply queue with `conversation_handle` routing | **Support both**: default to dynamic per-instance reply queue in `AutoCreate` mode, and allow explicit `ReplyEndpointName` (pre-provisioned static queue/service) in `ValidateOnly`/`None` least-privilege deployments! |
| `OQ-04` | Self-dialog target `'CURRENT DATABASE'` vs. explicit broker GUID for `DelayedRetry` | Always use `'CURRENT DATABASE'` for `[//servicebroker.net/services/system/retry]` | **`'CURRENT DATABASE'`** ensures delayed retries always stay local to the database even if multiple databases share an instance. |
