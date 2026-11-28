# 07 - Transaction, Acknowledgement & Delivery Semantics

**Document ID:** `SPEC-07`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Broker-held transactional `SEND`/`RECEIVE` mechanics inside `ServiceBroker.Net.Service`, gRPC streaming explicit `ACK`/`NACK` and delivery leases, atomic consume-and-forward (`FR-047`), batch transactions, savepoint failure isolation, crash recovery, delivery guarantees, and client idempotency expectations.

> **v2.0 Architecture Note ([ADR-011](adr/ADR-011.md)):** Direct client-side SQL transaction sharing (`ITransactionalBus`, `ConsumeContext.Database`, `TransactionScope` enlistment — v1.0 `FR-033`–`FR-035` / `ADR-005`) is **superseded**. All SQL Server transactions execute strictly inside `ServiceBroker.Net.Service`; `ServiceBroker.Net.Client` achieves zero-loss durability through broker-held `RECEIVE` transactions paired with explicit gRPC `ACK`/`NACK` and atomic consume-and-forward (`FR-046`, `FR-047`).

---

## 1. Fundamental Distinction: Three Delivery & Atomicity Layers

ServiceBroker.NET v2.0 explicitly distinguishes three guarantee boundaries:

1. **SQL Server Service Broker Storage Transport (Exactly-Once-In-Order — EOIO):**
   - Inside SQL Server, every committed `SEND` is delivered **exactly once** and **in exact sequence order** within its dialog/conversation group to the destination native queue—even across instance restarts.
2. **Broker Messaging Pipeline Atomicity (Atomic Consume-and-Forward — `FR-047`):**
   - When a `Client` consumer handles an incoming message and calls `context.SendAsync`, `context.PublishAsync`, or `context.RespondAsync`, those outgoing operations buffer locally on the `ConsumeContext` and transmit inside the gRPC `ACK` frame.
   - `ServiceBroker.Net.Service` executes the `RECEIVE` commit together with all downstream `SEND`, multicast `PUBLISH`, and `RESPOND` statements inside **one single ACID SQL Server transaction**. Either the incoming message is consumed AND all downstream pipeline messages commit, or neither happens!
3. **Client Application Side Effects (At-Least-Once):**
   - Because `ServiceBroker.Net.Client` executes user consumer logic across a gRPC network boundary (and may write to its own database or call external HTTP APIs), application-level processing is strictly **at-least-once**: if a `Client` crashes *after* updating its own database but *before* `ServiceBroker.Net.Service` commits the `ACK`, the message will be redelivered. Consumers performing external or domain-DB side effects **MUST be idempotent**, keyed by immutable `context.MessageId` (UUIDv7).

---

## 2. Transactional `SEND`, `PUBLISH` & Atomic Batches (`ServiceBroker.Net.Service`)

### 2.1 Single-Message RPC (`Send` / `Publish`)
- On receiving a gRPC `Send` or `Publish` request, `ServiceBroker.Net.Service` opens a pooled `SqlConnection`, starts a local `SqlTransaction` (`ReadCommitted`), acquires dialog handle(s) from `DialogPoolManager`, executes single-handle or multicast `SEND ON CONVERSATION`, and executes `CommitAsync`.
- `Service` returns gRPC `OK` to `Client` **only after** `CommitAsync` succeeds in SQL Server.
- If `CommitAsync` fails, `Service` returns a retriable/terminal gRPC error and zero messages appear in any queue.

### 2.2 Atomic Multi-Message Batches (`SendBatchAsync` / `PublishBatchAsync` — `FR-047`)
- A `Client` calling `ISendEndpoint.SendBatchAsync` or `IPublishEndpoint.PublishBatchAsync` sends all envelopes in one atomic gRPC batch request.
- `ServiceBroker.Net.Service` executes all `SEND` / multicast `SEND` statements inside **one single SQL Server transaction**: either all messages in the batch commit together, or zero messages commit.

### 2.3 Autonomous Dialog Pool Creation (Rollback Immunity)
- Whenever `DialogPoolManager` inside `ServiceBroker.Net.Service` must lazily create or rotate a dialog slot (`BEGIN DIALOG CONVERSATION` + `INSERT`/`UPDATE` into `[sb].[DialogPool]`), it MUST execute that creation on a **separate short-lived connection inside `new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled)`** *before* executing `SEND` on the active batch or receive transaction.
- **Guarantee:** Even if a batch transaction or outer `RECEIVE` transaction rolls back, the newly created pooled dialog handle remains committed, valid, and reusable in `[sb].[DialogPool]`, and zero MSDTC escalation ever occurs on Linux or Azure SQL MI!

---

## 3. Broker-Held Transactional `RECEIVE`, gRPC `ACK`/`NACK` & Delivery Leases (`FR-046`)

Service Broker has **no separate `ACK`/`NACK` SQL command**—the SQL Server transaction *is* the acknowledgement. `ServiceBroker.Net.Service` bridges this to `ServiceBroker.Net.Client` cleanly over bidirectional gRPC `ConsumeStream`:

1. **Credit-Gated Dequeue:** `Service` only executes `WAITFOR (RECEIVE)` when at least one connected `Client` stream has available concurrency credit (`Credits > 0`), preventing messages from being locked in SQL Server without a ready consumer.
2. **Broker-Held Transaction & Conversation Group Lock:** `Service` executes `BEGIN TRANSACTION`, runs `WAITFOR (RECEIVE TOP(@batch))` (acquiring SQL Server's exclusive Conversation Group Lock), establishes `SAVE TRANSACTION sb_msg_{i}`, and pushes a `DeliveredMessage` frame (`deliveryId`, `envelopeBytes`, `brokerInfo`, `leaseExpiresAt`) to the `Client`.
3. **Delivery Lease & Automatic Heartbeat:**
   - Each delivery is bounded by `SqlServerTransportOptions.DeliveryLeaseTimeout` (default `30 seconds`) so a silently frozen client cannot hold a SQL transaction or conversation group lock indefinitely.
   - While `IConsumer<T>` (or Tier 1 immediate retry) is still actively executing, `ServiceBroker.Net.Client` automatically sends periodic `DeliveryHeartbeat` frames (every `DeliveryLeaseHeartbeatInterval`, default `10s`) to extend the lease up to `MaxDeliveryLeaseDuration` (default `5 minutes`).
4. **Explicit Client Settlement:**
   - **`DeliveryAck`:** Carries optional buffered `downstream_sends`, `downstream_publishes`, and `response_envelope_json_utf8`. `Service` executes all downstream SQL `SEND` / multicast `SEND` / `RESPOND` + `END CONVERSATION` statements inside the **exact same `RECEIVE` SQL transaction**, then runs `COMMIT TRANSACTION`.
   - **`DeliveryNack` (`DelayedRedelivery` / `DeadLetter` / `RequestFault` / `Discard`):** `Service` rolls back to `SAVE TRANSACTION sb_msg_{i}`, writes `[sb].[DelayedRetryState]` + `BEGIN CONVERSATION TIMER` (for delayed retry), sends to `[sb].[q_{endpoint}_dlq]` (for DLQ), sends the fault reply (for Request/Response), or discards (for `ExpiredMessagePolicy.Discard`), and executes `COMMIT TRANSACTION` (**`0` SQL rollbacks counted toward SQL Server's 5-rollback poison threshold**!).
5. **Unclean Disconnect / Lease Expiration:**
   - If the `Client` crashes (`SIGKILL`), the gRPC HTTP/2 stream drops, or `DeliveryLeaseTimeout` / `MaxDeliveryLeaseDuration` expires before settlement, `Service` executes a **full `ROLLBACK TRANSACTION`**, records the unacknowledged rollback in `PoisonMessageGuard` keyed by `(ConversationHandle, MessageSequenceNumber)`, and releases the conversation group lock so another consumer can process the message immediately (`NFR-001`).

---

## 4. Savepoint-Based Failure Isolation Inside `ServiceBroker.Net.Service`

```sql
-- Executed inside ServiceBroker.Net.Service SQL Receive Worker:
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

-- For each application message i in the batch:
SAVE TRANSACTION sb_msg_0;

-- Stream message i over gRPC to Client and await ACK / NACK / Disconnect / Lease Expiry:
--   On ACK:  Execute any piggybacked downstream SEND/PUBLISH/RESPOND on this same tx.
--   On NACK: ROLLBACK TRANSACTION sb_msg_0; (preserves RECEIVE & Conversation Group Lock!)
--            Then schedule DialogTimer OR SEND to native DLQ OR send RequestFault.

COMMIT TRANSACTION;
```

### 4.1 Handling Doomed SQL Transactions (`XACT_STATE() = -1`)
- Receive worker connections in `ServiceBroker.Net.Service` run with `SET XACT_ABORT OFF` by default so ordinary SQL errors keep `XACT_STATE() = 1` and permit savepoint rollbacks.
- If a deadlock (`1205`), broken connection, or fatal SQL error transitions the transaction to `XACT_STATE() = -1` (where `ROLLBACK TRANSACTION sb_msg_i` is illegal—SQL error `3931`), `Service` executes a full `ROLLBACK TRANSACTION`, disposes the broken connection if needed, records the failure in `PoisonMessageGuard`, backs off briefly, and notifies/recovers cleanly.

### 4.2 Batch Receive (`ReceiveBatchSize > 1`) Savepoint Behavior
- Messages `0 .. k-1` from the same locked conversation group are streamed sequentially to the client in exact `message_sequence_number` order, each bracketed by `SAVE TRANSACTION sb_msg_{i}`.
- If message `i` settles with `NACK` (DLQ or delayed retry), `ROLLBACK TRANSACTION sb_msg_{i}` isolates only message `i`, preserving committed downstream work for messages `0 .. i-1`.
- If the client disconnects mid-batch, the outer SQL transaction rolls back all messages `0 .. k-1` cleanly (preserving zero message loss; clients must handle redelivery idempotently).

---

## 5. Failure Scenarios & Crash Recovery Matrix

| Failure Scenario | What Happens in `Service` & SQL Server | Framework Recovery | Delivery Outcome |
| :--- | :--- | :--- | :--- |
| **Client consumer throws retryable exception (Tier 1 retries remain)** | `Service` holds open `RECEIVE` tx (refreshed via heartbeat); `Client` discards buffered downstream messages and retries in-process. | Subsequent attempt succeeds -> `Client` sends `ACK` -> `Service` commits atomically. | Processed once; zero leaked downstream messages. |
| **Client exhausts immediate retries (delayed retries configured)** | `Client` sends `NACK(DelayedRedelivery)`; `Service` rolls back savepoint `sb_msg_i`, writes `DelayedRetryState` + `BEGIN CONVERSATION TIMER`, commits outer tx. | `DialogTimer` fires later on `[sb].[q_retry]` and re-enqueues message to target queue. | Processed on delayed retry; `0` SQL rollbacks. |
| **Client exhausts all retries or hits `Ignore<T>()`** | `Client` sends `NACK(DeadLetter)`; `Service` rolls back savepoint, sends fault envelope to `[sb].[q_{endpoint}_dlq]`, commits outer tx. | Message sits durably in native DLQ for WebUI / Management API inspection and replay. | Quarantined in DLQ; zero loss; `0` SQL rollbacks. |
| **Client process killed (`SIGKILL`) or network drops mid-consume** | gRPC stream aborts immediately (or lease expires); `Service` executes full `ROLLBACK TRANSACTION` and increments `PoisonMessageGuard`. | Message stays at head of SQL queue; another healthy `Client` receives it immediately. | At-least-once; zero loss (`NFR-001`). |
| **`ServiceBroker.Net.Service` killed (`SIGKILL`) mid-consume** | SQL Server detects closed TCP session and rolls back uncommitted `RECEIVE` tx automatically. | Surviving `Service` replica (or restarted `Service`) + reconnected `Client` redeliver message. | At-least-once; zero loss (`NFR-001`). |
| **Network drops after `Service` executes `COMMIT`, before gRPC `ACK` completion reaches `Client`** | SQL Server committed `RECEIVE` + all downstream `SEND`s atomically. | `Client` logs transport warning and reconnects stream cleanly; message is already committed. | Pipeline committed once; no duplicate downstream sends. |
| **SQL Server restarts or `KILL <spid>` mid-flight** | SQL Server rolls back uncommitted transactions; committed queue messages persist durably. | `Service` SQL workers enter exponential backoff and reconnect automatically; `Client` streams resume transparently. | Zero committed messages lost (`NFR-001`). |
| **Deadlock victim (`1205`) inside `Service`** | SQL Server dooms transaction (`XACT_STATE() = -1`). | `Service` catches `1205`, performs full rollback, applies short jittered backoff (`50ms–500ms`), message redelivers. | Processed cleanly on redelivery. |
| **Database restored with `NEW_BROKER`** | SQL Server terminates existing dialogs and assigns new `service_broker_guid`. | `Service` detects GUID change or invalid handle (`8426`), purges `[sb].[DialogPool]`, recreates pooled dialogs cleanly. | New traffic resumes automatically. |

---

## 6. Ordering Guarantees & Limitations

1. **Strict FIFO Ordering (`PartitionKey` set):**
   - Guaranteed across all messages routed to the same pooled dialog slot while that dialog is active.
   - **Limitation 1 (Delayed Retries Break FIFO):** Sending `NACK(DelayedRedelivery)` commits the original `RECEIVE` and releases the conversation group lock, allowing subsequent messages for the same `PartitionKey` to proceed ahead of the retried message. Endpoints requiring strict head-of-line FIFO MUST disable delayed retries and use immediate retries only.
   - **Limitation 2 (Dialog Rotation Boundary):** Brief overlap can occur at `MaxMessagesPerDialog`/`MaxDialogAge` rotation boundaries unless `StrictOrderingMode = true` is enabled on `ServiceBroker.Net.Service`.
2. **Unordered High-Concurrency (`PartitionKey == null`):**
   - Messages distribute across `DialogPoolSize` dialogs; global queue arrival order is **not** preserved across concurrent workers (by design, for throughput).
3. **Multi-System / Client Domain-DB Atomicity:**
   - Because `ServiceBroker.Net.Client` does not share a SQL transaction with `ServiceBroker.Net.Service`, atomic coordination between a client's *own* domain database and the broker requires application-level idempotency or a client-side transactional outbox pattern.

---

## 7. Idempotency Expectations for Client Application Developers

Because any networked client-server messaging system can redeliver a message after a crash or timeout:
- Every message carries a globally unique, immutable `context.MessageId` (UUIDv7) preserved across immediate retries, delayed redeliveries, crash redeliveries, and WebUI/API DLQ replays (`sb-original-message-id`).
- **Best Practice:** Consumers writing to their own database or calling external APIs (e.g., Stripe, email gateways) SHOULD record `context.MessageId` in an application inbox/deduplication table (inside their own DB transaction) or pass `context.MessageId` as the external idempotency key.
- **No Built-In Global Deduplication Table in v2.0:** `ServiceBroker.Net.Service` intentionally avoids maintaining an unbounded global deduplication table in SQL Server; each consuming service chooses the idempotency retention window appropriate to its domain.
