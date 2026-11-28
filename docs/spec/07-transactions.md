# 07 - Transaction and Delivery Semantics

**Document ID:** `SPEC-07`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Transactional SEND/RECEIVE mechanics, application transaction integration, acknowledgement semantics, savepoint isolation, failure/crash scenarios, delivery guarantees, and idempotency expectations.

---

## 1. Fundamental Distinction: Transport Delivery vs. Application Processing

ServiceBroker.NET explicitly distinguishes two frequently conflated guarantees:

1. **SQL Server Service Broker Transport Delivery (Exactly-Once-In-Order — EOIO):**
   - At the **database queue transport layer**, SQL Server Service Broker guarantees that every committed `SEND` is delivered **exactly once** and **in exact sequence order** within its dialog/conversation group to the destination queue—even across network interruptions or instance restarts.
2. **Application-Level Message Processing (At-Least-Once vs. Effectively-Once):**
   - **Pure SQL Server Same-Database Side Effects (Effectively-Once / Atomic):** When a consumer performs ALL its state mutations inside the **same SQL Server database** using `context.Database.Connection` and `context.Database.Transaction`, the `RECEIVE`, domain table updates, and any downstream `SEND` commit or roll back in a **single local ACID transaction**. Assuming the commit succeeds, business state is updated **exactly once** with zero dual-write window!
   - **External Side Effects (At-Least-Once):** When a consumer calls external HTTP APIs, sends emails, writes to another database, or triggers non-transactional side effects—OR if the process/network crashes **after** `COMMIT TRANSACTION` succeeds in SQL Server before the `.NET` client receives the TCP commit ACK—processing guarantees are strictly **at-least-once**. Consumers performing non-SQL side effects **MUST be idempotent**.

---

## 2. Transactional SEND & PUBLISH

### 2.1 Standalone Mode (`IBus` / `IPublishEndpoint` / `ISendEndpoint`)
- Opens a pooled `SqlConnection`, starts a local `SqlTransaction` (`ReadCommitted`), acquires dialog handle(s), executes `SEND ON CONVERSATION`, and commits.
- If the dialog pool needs to lazily create a dialog (`BEGIN DIALOG CONVERSATION` + `INSERT INTO [sb].[DialogPool]`), that creation commits cleanly (see Section 2.3 for application-transaction interaction!).
- If `CommitAsync` fails or throws, no message is placed in the destination queue.

### 2.2 Application-Enlisted Mode (`ITransactionalBus.UseTransaction(conn, tx)`)
- Uses the caller's exact open `SqlConnection` and active `SqlTransaction`.
- **Crucial Design Subtlety — Dialog Pool Creation Inside Caller Transactions:**
  - Suppose a caller starts a SQL transaction `T1`, calls `txBus.PublishAsync(orderSubmitted, cancellationToken)`, and then **rolls back `T1`**.
  - If `BEGIN DIALOG CONVERSATION` and `INSERT INTO [sb].[DialogPool]` ran inside `T1`, rolling back `T1` would roll back the newly created dialog, leaving the in-memory `DialogPoolManager` cache holding a **non-existent dialog handle**!
  - **Specification Rule:** When `DialogPoolManager` must create a brand-new dialog slot (cache miss / rotation), it MUST create and persist the dialog in `[sb].[DialogPool]` on a **separate short-lived autonomous connection/transaction** *before* executing `SEND ON CONVERSATION (@handle)` on the caller's transaction `T1`!
  - Result: If `T1` rolls back, the `SEND` rolls back cleanly (zero messages sent), while the pooled dialog handle remains valid and reusable for future transactions!

### 2.3 Ambient `TransactionScope` Compatibility
- When an ambient `System.Transactions.Transaction.Current` exists and the user has NOT explicitly called `UseTransaction(connection, transaction)`:
  - `Microsoft.Data.SqlClient` automatically enlists the opened connection in the local SQL Server transaction.
  - **Warning / Limitation:** Opening a *second* simultaneous connection to SQL Server inside the same `TransactionScope` (e.g., if `DialogPoolManager` opens an autonomous connection) can trigger **MSDTC escalation** (which fails on Linux or Azure SQL Managed Instance without DTC!).
  - Therefore, when `Transaction.Current != null`, autonomous dialog creation MUST run inside `new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled)` so it never promotes the caller's local transaction to a distributed MSDTC transaction!

---

## 3. Transactional RECEIVE & Acknowledgement Semantics

Service Broker has **no separate `ACK`/`NACK` RPC** like RabbitMQ or Azure Service Bus. **The SQL Server transaction IS the acknowledgement:**

- **Dequeue (`RECEIVE`):** Removes the row(s) logically from the queue *within the active transaction* and acquires an exclusive **Conversation Group Lock**. Other workers cannot see or receive messages from that conversation group while the transaction is open.
- **Acknowledge (`COMMIT TRANSACTION`):** Permanently removes the message(s) from the queue (when `RETENTION = OFF`) and releases the conversation group lock.
- **Negative Acknowledge (`ROLLBACK TRANSACTION`):** Restores the message(s) back to the head of the queue in exact order and releases the conversation group lock. **WARNING:** Rolling back counts toward SQL Server's 5-rollback automatic poison message threshold (`POISON_MESSAGE_HANDLING = ON`).

---

## 4. Savepoint-Based Failure Isolation (Consumer Execution)

To enable **both** atomic consumer DB updates **and** safe retries / dead-lettering without rolling back the outer `RECEIVE` transaction (and without incrementing SQL Server's 5-rollback poison counter for ordinary business exceptions), ServiceBroker.NET uses **T-SQL Savepoints**:

```sql
-- Outer worker transaction:
BEGIN TRANSACTION;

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
), TIMEOUT @timeoutMs;

-- Before invoking consumer for message i:
SAVE TRANSACTION sb_msg_0;

-- User consumer executes SQL updates + downstream SENDs on this same connection/tx.
-- If consumer throws a retryable/terminal exception AND XACT_STATE() = 1:
ROLLBACK TRANSACTION sb_msg_0;  -- Undoes ONLY consumer writes & downstream SENDs!
                                -- RECEIVE and Conversation Group Lock remain INTACT!

-- Now, either retry (re-creating SAVE TRANSACTION sb_msg_0),
-- OR schedule delayed retry (BEGIN CONVERSATION TIMER),
-- OR route to DLQ (SEND ON CONVERSATION @dlqHandle),
-- and finally:
COMMIT TRANSACTION;
```

### 4.1 Handling Doomed Transactions (`XACT_STATE() = -1`)
In SQL Server, certain errors (deadlock victim error `1205`, severe conversion errors when `SET XACT_ABORT ON`, lock timeouts under `XACT_ABORT ON`, or connection loss) transition the transaction to an **uncommittable (doomed) state** (`XACT_STATE() = -1`).
- In SQL Server, `ROLLBACK TRANSACTION <savepoint_name>` is **illegal** when `XACT_STATE() = -1` (raises error `3931`).
- **Mandatory Framework Behavior:**
  1. Receive connections run with `SET XACT_ABORT OFF` by default so ordinary constraint/data errors keep `XACT_STATE() = 1` and allow savepoint rollback.
  2. Before attempting savepoint rollback, the worker checks transaction state (either via `SELECT XACT_STATE()` or catching SQL error `3931` / connection closed).
  3. If `XACT_STATE() = -1` or the connection is broken: the worker executes a **full `ROLLBACK TRANSACTION`**, disposes the broken connection if needed, records the unrecoverable failure in the in-memory `PoisonMessageGuard`, backs off briefly, and lets the message be redelivered cleanly.

### 4.2 Batch Receive (`ReceiveBatchSize > 1`) Savepoint Behavior
- When `ReceiveBatchSize > 1`, messages `0 .. k-1` from the same conversation group are processed sequentially in `message_sequence_number` order inside one outer transaction, each bracketed by its own savepoint `sb_msg_{i}`.
- If message `i` fails and is moved to DLQ (or scheduled for delayed retry), its savepoint rolls back ONLY message `i`'s consumer work, preserving committed work for messages `0 .. i-1`!
- **Ordering Caution:** If strict in-order halting is required for a partitioned endpoint (i.e., message `i+1` MUST NOT run if message `i` failed and entered delayed retry), set `ReceiveBatchSize = 1` and avoid delayed retries (or configure `StopOnBatchFailure = true` which rolls back remaining batch messages).

---

## 5. Failure Scenarios & Crash Recovery Matrix

| Failure Scenario | What Happens in SQL Server | Framework Recovery | Delivery Outcome |
| :--- | :--- | :--- | :--- |
| **Consumer throws `InvalidOperationException` (retries remain)** | Savepoint rolls back consumer DB writes; `RECEIVE` stays open. | Immediate retry executes with fresh savepoint. | Processed once on retry success. |
| **Consumer exhausts immediate retries (delayed retries configured)** | Savepoint rolls back consumer DB writes; `DelayedRetryState` + `DialogTimer` written; outer tx commits. | `DialogTimer` fires later and re-sends message to target queue. | Processed once on delayed retry. |
| **Consumer exhausts all retries** | Savepoint rolls back consumer DB writes; fault envelope sent to DLQ service; outer tx commits. | Message sits durably in `[sb].[q_{endpoint}_dlq]` for inspection/replay. | Quarantined in DLQ; zero loss. |
| **Worker process killed (`SIGKILL`) mid-consume** | SQL Server detects closed TCP session and automatically rolls back the uncommitted `RECEIVE` tx. | Another worker (or restarted host) receives the message immediately. | At-least-once (duplicate if external HTTP call already succeeded before crash). |
| **Network drops after `COMMIT` sent, before ACK received by .NET** | SQL Server committed the transaction (`RECEIVE` + consumer SQL work). | Client sees `SqlException` on `CommitAsync`; does NOT retry `ConsumeAsync`. | SQL work committed once; message removed. |
| **SQL Server restarts mid-flight** | SQL Server crash recovery rolls back all uncommitted transactions; committed queue messages persist in transaction log/data files. | Workers enter exponential backoff and automatically reconnect when SQL Server comes online. | Zero committed messages lost. |
| **Deadlock victim (`1205`) during consume** | SQL Server rolls back / dooms transaction (`XACT_STATE() = -1`). | Worker catches `1205`, performs full rollback, applies short jittered backoff, message redelivers. | Processed cleanly on redelivery. |
| **Database restored with `NEW_BROKER`** | All existing dialogs terminated with error; new `service_broker_guid`. | Startup / pool manager detects GUID change or invalid handle (`8426`), purges `[sb].[DialogPool]`, recreates dialogs. | New traffic resumes automatically; in-flight pre-restore dialogs lost (SQL Server behavior). |

---

## 6. Ordering Guarantees & Limitations

1. **Strict FIFO Ordering (`PartitionKey` set):**
   - Guaranteed across all messages routed to the same pooled dialog slot while that dialog is active.
   - **Limitation 1 (Delayed Retries Break FIFO):** Moving a failed message to a delayed retry timer commits the original `RECEIVE` and releases the conversation group lock, allowing subsequent messages for the same `PartitionKey` to proceed ahead of the retried message. Endpoints requiring strict head-of-line FIFO blocking MUST disable delayed retries (`UseDelayedRedelivery` omitted) and configure immediate retries only.
   - **Limitation 2 (Dialog Rotation Boundary):** When a dialog slot rotates at `MaxMessagesPerDialog`/`MaxDialogAge`, a brief overlap can occur where the last message on the retiring dialog and the first message on the new dialog reside in two distinct conversation groups. For ultra-strict FIFO endpoints, configure `StrictOrderingMode = true` (waits for `EndDialog` ack before activating the replacement slot, or uses `MaxDialogAge = Timeout.InfiniteTimeSpan` / manual maintenance rotation).
2. **Unordered High-Concurrency (`PartitionKey == null`):**
   - Messages distribute across `DialogPoolSize` dialogs; global queue arrival order is **not** preserved across concurrent workers (by design, for throughput).
3. **Cross-Database / Multi-Resource Transactions:**
   - ServiceBroker.NET does **not** guarantee atomic transactions spanning two separate SQL Server instances or SQL Server + external REST APIs without application-level idempotency / Sagas / Outbox patterns.

---

## 7. Idempotency Expectations for Application Developers

Because any distributed system with crashes or external side effects can deliver a message more than once:
- Every message carries a globally unique, immutable `context.MessageId` (UUIDv7) preserved across immediate retries, delayed redeliveries, crash redeliveries, and DLQ replays (`sb-original-message-id`).
- **Recommendation for External Side Effects:** Consumers calling external APIs (e.g., Stripe, email gateways) SHOULD pass `context.MessageId` as the external idempotency key or record processed `MessageId`s in an application deduplication table within `context.Database.Transaction`.
- **No Built-In Deduplication Table in v1.0:** ServiceBroker.NET intentionally does not maintain an unbounded global deduplication table in v1.0 (avoiding hidden storage growth); consumers choose the deduplication retention window appropriate to their domain.
