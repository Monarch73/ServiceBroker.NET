# 08 - Error Handling and Reliability

**Document ID:** `SPEC-08`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Multi-tier retry policies, native `DialogTimer` delayed redelivery, poison message defense, native DLQ routing, Service Broker conversation error handling, outage/crash recovery, and failure diagnostics.

---

## 1. Defense-in-Depth Reliability Model

ServiceBroker.NET structures error handling into **four ordered tiers**, minimizing unnecessary SQL rollbacks while guaranteeing no message is silently dropped and no single bad message stalls an entire queue:

```mermaid
flowchart TD
    Msg["Message Received (RECEIVE tx open)"] --> Deser{"Valid Envelope &amp; Payload?"}
    Deser -- No --> DLQ["Tier 4: Native DLQ Service<br/>(reason: DeserializationFailed)"]
    Deser -- Yes --> Exp{"Expired (ExpiresAt &lt; Now)?"}
    Exp -- Yes --> ExpPol["ExpiredMessagePolicy<br/>(Discard or DLQ)"]
    Exp -- No --> T1["Tier 1: Immediate In-Process Retries<br/>(Savepoint rollback between attempts)"]
    T1 -- Success --> Commit["COMMIT TRANSACTION"]
    T1 -- "Fatal / Exhausted &amp; Delayed Configured" --> T2["Tier 2: Delayed Redelivery<br/>(Savepoint rollback -> DelayedRetryState + BEGIN CONVERSATION TIMER -> COMMIT)"]
    T1 -- "Non-Retryable / No Delayed Retries Left" --> DLQ
    T2 -- "Timer Fires on q_retry" --> Requeue["Re-SEND to Target Service<br/>(sb-redelivery-count++)"]
    Requeue --> Msg
    DLQ --> Commit
    T1 -. "Crash / XACT_STATE() = -1" .-> T3["Tier 3: Poison Message Guard<br/>(Full Rollback -> Track by Handle+Seq -> Quarantine before 5th rollback -> Native SQL POISON_MESSAGE_HANDLING safety net)"]
```

---

## 2. Tier 1: Immediate (In-Process) Retry Policies

Immediate retries handle brief transient failures (transient HTTP 503, temporary lock contention, brief dependency hiccups) without paying the cost of re-enqueuing a message.

### 2.1 Supported Retry Policies
- `None()`: Zero retries.
- `Immediate(int retryLimit)`: Retry immediately with zero delay.
- `Interval(int retryLimit, TimeSpan interval)`: Fixed delay between attempts.
- `Intervals(params TimeSpan[] intervals)`: Explicit sequence of delays (e.g., `100ms, 500ms, 2s`).
- `Exponential(int retryLimit, TimeSpan minInterval, TimeSpan maxInterval, TimeSpan? delta = null, bool useJitter = true)`: Exponential backoff with full jitter to avoid thundering herds.

### 2.2 Exception Filtering
- `Handle<TException>(Func<TException, bool>? predicate = null)`: Allowlist of retryable exceptions.
- `Ignore<TException>(Func<TException, bool>? predicate = null)`: Denylist of terminal exceptions (e.g., `ArgumentException`, `ValidationException`, `JsonException`) that bypass retries immediately.
- Default behavior when neither is specified: retry all non-fatal exceptions except `MessageSerializationException` and `OperationCanceledException` (when host shutdown token is signaled).

### 2.3 Transaction Duration Guard for Immediate Retries
Because immediate retries keep the outer SQL `RECEIVE` transaction (and Conversation Group Lock) open:
- Immediate retry delays SHOULD be short (milliseconds to a few seconds).
- The configuration validator emits a warning if the sum of immediate retry delays exceeds `30 seconds` (recommending **Delayed Redelivery** for longer waits to avoid long-running SQL transactions and transaction log pinning!).
- Before each retry attempt, `ROLLBACK TRANSACTION sb_msg_i` reverts partial consumer SQL writes and `SAVE TRANSACTION sb_msg_i` establishes a clean savepoint.

---

## 3. Tier 2: Delayed Redelivery (Native `BEGIN CONVERSATION TIMER`)

For longer backoff windows (10 seconds, 1 minute, 15 minutes, 1 hour) where holding a SQL transaction open is unacceptable:

1. **Scheduling (inside active receive transaction):**
   - Roll back consumer savepoint `sb_msg_i`.
   - Clone the envelope with `headers["sb-redelivery-count"] = (current + 1).ToString()`, update `headers["sb-retry-count"]`.
   - Open a local self-dialog on `[//servicebroker.net/services/system/retry]` (`ON CONTRACT [//servicebroker.net/v1/contracts/retry]`).
   - `INSERT` `(ConversationHandle, TargetService, PartitionKey, EnvelopeBody, ScheduledAtUtc, DueAtUtc, AttemptNumber)` into `[sb].[DelayedRetryState]`.
   - Execute `BEGIN CONVERSATION TIMER (@timerHandle) TIMEOUT = @delaySeconds;` (minimum 1 second; integer seconds per SQL Server syntax).
   - `COMMIT` the outer receive transaction—immediately releasing the SQL connection, transaction log hold, and conversation group lock!
2. **Timer Expiration & Forwarding (`DelayedRetryWorker`):**
   - A dedicated lightweight worker runs `WAITFOR (RECEIVE TOP (10) conversation_group_id, conversation_handle, message_sequence_number, message_type_name, message_body FROM [sb].[q_retry]), TIMEOUT 5000` (zero table polling!).
   - When `http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer` arrives for `@timerHandle`:
     - Within a single SQL transaction:
       - `DELETE FROM [sb].[DelayedRetryState] OUTPUT DELETED.* WHERE ConversationHandle = @timerHandle`.
       - Acquire an active dialog handle for `TargetService` (respecting `PartitionKey`).
       - `SEND ON CONVERSATION (@targetHandle) MESSAGE TYPE [//servicebroker.net/v1/messages/envelope] (@EnvelopeBody)`.
       - `END CONVERSATION @timerHandle;` (both sides are local; handle the resulting `EndDialog` cleanly on `[sb].[q_retry]`).
       - `COMMIT TRANSACTION`.
   - **Crash Safety:** If the application crashes while waiting for a 5-minute retry timer, the timer and `[sb].[DelayedRetryState]` row remain durably persisted in SQL Server. Upon restart, `DialogTimer` fires immediately (if overdue) and redelivers the message!

---

## 4. Tier 3: Native `POISON_MESSAGE_HANDLING` vs. Framework Poison Defense

### 4.1 Native SQL Server `POISON_MESSAGE_HANDLING` Reality
SQL Server Service Broker ships with built-in poison message detection (`CREATE QUEUE [sb].[q_orders] WITH POISON_MESSAGE_HANDLING (STATUS = ON)`):
- **Mechanism:** Whenever transactions containing a `RECEIVE` statement on a queue roll back **5 consecutive times** (at the queue level—whether caused by the same bad message rolling back 5 times OR 5 different consecutive transactions rolling back), SQL Server **automatically sets `STATUS = OFF` (`is_receive_enabled = 0`) on the entire queue** and raises the `BROKER_QUEUE_DISABLED` event notification (and `Broker:Queue Disabled` trace event).
- **Why Native Detection Alone Is Insufficient:** Disabling the entire queue stops processing for **all healthy messages** behind the poison message until a DBA investigates, extracts/removes the poison message, and runs `ALTER QUEUE [sb].[q_orders] WITH STATUS = ON`. Relying on `ROLLBACK` for application retries would therefore trip the 5-rollback outage switch on ordinary transient errors!

### 4.2 Side-by-Side: Native `POISON_MESSAGE_HANDLING` vs. Framework Retries & DLQ

| Dimension | Native `POISON_MESSAGE_HANDLING (STATUS = ON)` | ServiceBroker.NET Managed Retries & Native DLQ |
| :--- | :--- | :--- |
| **Trigger** | 5 consecutive outer `RECEIVE` transaction rollbacks on the queue | Managed consumer exception, deserialization failure, or `PoisonMessageGuard` rollback count `>= 3` |
| **Counter Tracking** | Internal SQL Server per-queue consecutive rollback counter (opaque to apps) | Explicit per-message counters: `RetryAttempt` (immediate), `sb-redelivery-count` (envelope header across `DialogTimer`), and `(Handle, Seq)` rollback tracker |
| **Blast Radius** | **Entire queue disabled** (`is_receive_enabled = 0`); blocks all healthy traffic | **Single message isolated** to `[sb].[q_{endpoint}_dlq]`; queue stays `ON` and healthy messages continue |
| **Consumer DB Side Effects** | Rolled back via full transaction rollback | Rolled back via `ROLLBACK TRANSACTION sb_msg_i` savepoint while preserving `RECEIVE` |
| **Crash-Loop Immunity (`SIGKILL`/OOM)** | **Yes** — survives process crashes inside SQL Server engine | No (in-memory guard resets if process crashes before quarantine) |
| **Role in ServiceBroker.NET** | **Retained (`STATUS = ON`, default) as last-resort crash-loop circuit breaker** (configurable via `EnableNativePoisonMessageHandling`) | **Primary error-handling path** — keeps SQL rollback count at `0` for all normal exceptions |

### 4.3 Layered Poison Defense
1. **Layer A — Savepoint Isolation (Prevents Rollbacks):** Normal application exceptions never roll back the outer `RECEIVE` transaction; they roll back only to `SAVE TRANSACTION sb_msg_i`, apply framework-managed retry counters (immediate or `DialogTimer` delayed), or route to native DLQ and **`COMMIT`** (`0` rollbacks counted by SQL Server).
2. **Layer B — In-Process `PoisonMessageGuard` (Catches `XACT_STATE() = -1` Loops):**
   - Tracks consecutive outer rollbacks keyed by `(ConversationHandle, MessageSequenceNumber)` in a bounded in-memory LRU cache (`MaxEntries = 10,000`).
   - If the same `(ConversationHandle, MessageSequenceNumber)` fails with an uncommittable rollback `>= PoisonRollbackThreshold` times (default **`3`**, strictly `< 5` SQL Server threshold!):
     - On the next `RECEIVE`, BEFORE invoking the user consumer, the worker immediately routes the raw message to the endpoint's native DLQ service (`reason: "PoisonMessageQuarantined"`) and `COMMIT`s (resetting SQL Server's consecutive rollback counter to `0`!).
   - **Note on Deadlocks (`1205`):** Transient SQL deadlocks increment a separate deadlock counter (default limit `4` before quarantine) with randomized backoff (`50ms–500ms`) so transient deadlocks don't prematurely dead-letter valid messages.
3. **Layer C — Native `POISON_MESSAGE_HANDLING (STATUS = ON)` (Hard Crash Circuit Breaker):**
   - If a message causes a native process crash (`StackOverflowException`, OOM kill, native segfault) where in-memory state is lost every time, SQL Server's built-in 5-rollback detector safely disables the queue to stop an infinite crash-restart loop.
   - Receive workers monitor for SQL error `9617` (`The service queue '<queueName>' is currently disabled`) and `sys.service_queues.is_receive_enabled = 0`:
     - Log `Critical` alert (`EventId = 5001`, actionable remediation SQL `ALTER QUEUE [sb].[q_<endpoint>] WITH STATUS = ON`).
     - Increment `servicebroker.queue.disabled` gauge/counter.
     - Transition `ServiceBrokerHealthCheck` to **`Unhealthy`**.
   - DBAs may additionally attach a native SQL Server `CREATE EVENT NOTIFICATION [sb_queue_disabled] ON QUEUE [sb].[q_<endpoint>] FOR BROKER_QUEUE_DISABLED TO SERVICE N'<alertService>', 'CURRENT DATABASE'` for database-level paging independent of application hosts.
   - Advanced operators who explicitly prefer never auto-disabling queues may configure `QueueOptions.EnableNativePoisonMessageHandling = false` (emits `POISON_MESSAGE_HANDLING (STATUS = OFF)`), though keeping `true` is strongly recommended.

---

## 5. Tier 4: Native Dead-Letter Queue (DLQ) Strategy

- Every receive endpoint `{endpoint}` has a paired native Service Broker queue `[sb].[q_{endpoint}_dlq]` and service `//servicebroker.net/services/{endpoint}/dlq`.
- Messages are routed to DLQ for the following `DeadLetterReason` values:
  - `RetryExhausted` — All immediate + delayed retries failed.
  - `NonRetryableException` — Exception matched `Ignore<T>()` or policy was `None`.
  - `DeserializationFailed` — Malformed UTF-8/JSON or missing required envelope fields.
  - `UnhandledMessageType` — No consumer registered for `messageType` (when `UnhandledMessagePolicy = MoveToDeadLetter`).
  - `MessageExpired` — `expiresAt < UtcNow` (when `ExpiredMessagePolicy = MoveToDeadLetter`).
  - `PoisonMessageQuarantined` — Exceeded uncommittable rollback threshold in `PoisonMessageGuard`.
- **DLQ Dialog Pool:** Each endpoint maintains a dedicated pooled dialog to its own DLQ service (lazily initialized on autonomous connection so it never conflicts with the receive transaction).
- **DLQ Consumption & Replay:**
  - DLQ queues are **not** consumed automatically by default; messages sit durably until operators inspect/replay them using `servicebroker-cli dlq peek` / `servicebroker-cli dlq replay` (Phase 11) or a custom user DLQ consumer.
  - On replay, the CLI strips fault headers (preserving `sb-original-message-id`), resets `sb-redelivery-count = 0`, adds `sb-replayed-at`, and `SEND`s the original envelope back to the original endpoint service inside a single transaction with `RECEIVE` from the DLQ queue.

---

## 6. Service Broker Conversation Errors & Dialog Termination

Service Broker itself can emit protocol-level errors on a dialog (`http://schemas.microsoft.com/SQL/ServiceBroker/Error`) with an XML body:

```xml
<Error xmlns="http://schemas.microsoft.com/SQL/ServiceBroker/Error">
  <Code>-8490</Code>
  <Description>Cannot find the remote service '//servicebroker.net/services/billing' because it does not exist.</Description>
</Error>
```

### Handling Rules:
1. **On Bus Initiator Queue (`[sb].[q_{app}_bus]`):**
   - Parse `<Code>` and `<Description>` using `XDocument` (with `DtdProcessing.Prohibit` for XXE safety!).
   - Log a structured `Error` event with `ConversationHandle`, `ErrorCode`, `ErrorDescription`, and `ServiceName`.
   - Increment `servicebroker.dialog.errors` metric.
   - Notify `DialogPoolManager.InvalidateHandleAsync(handle)` so no producer attempts to `SEND` on the dead handle.
   - Execute `END CONVERSATION @handle;` and `COMMIT`.
2. **On Receive Endpoint Queues (`[sb].[q_{endpoint}]`):**
   - Parse XML error, log `Error`, emit metric, execute `END CONVERSATION @handle;`, and `COMMIT`.
3. **On Reply Queue (`[sb].[q_reply_{instanceId}]`):**
   - Parse XML error, locate pending `TaskCompletionSource` for `@handle`, fail it with `ServiceBrokerException` (or `RequestTimeoutException` if error code `-8494` dialog lifetime exceeded!), execute `END CONVERSATION @handle;`, and `COMMIT`.
4. **On `EndDialog` (`http://schemas.microsoft.com/SQL/ServiceBroker/EndDialog`):**
   - On any queue: execute `END CONVERSATION @handle;` and `COMMIT` (and notify `DialogPoolManager` if it belonged to a pooled slot).

---

## 7. Recovery After Database Outages & Application Crashes

### 7.1 Transient SQL Server Error Classification
Workers treat the following `SqlException.Number` values (plus `TimeoutException` and `InvalidOperationException` on broken connections) as transient outage signals:
- Connection / network / failover: `-2` (timeout), `-1`, `2`, `53`, `64`, `233`, `10053`, `10054`, `10060`, `40197`, `40501`, `40613`, `49918`, `49919`, `49920`.
- Availability Group / Read-Only / Recovery: `921`, `924`, `926`, `952`, `3906`, `40540`, `40544`.
- Deadlock: `1205` (short jittered backoff `50ms–500ms`, not full outage backoff).

### 7.2 Outage Backoff Loop
- When a worker encounters a transient outage error:
  1. Safely rollback/dispose the broken connection.
  2. Mark worker state as `Reconnecting` (surfaced in health check).
  3. Wait using exponential backoff with full jitter: `500ms -> 1s -> 2s -> 4s -> 8s -> 16s -> 30s (cap)`.
  4. Attempt reconnect and resume `WAITFOR (RECEIVE)`.
  5. Reset backoff to `0` immediately upon the first successful `RECEIVE` (even if 0 rows returned on timeout).

### 7.3 Application Crash Recovery
- Because Service Broker queues, `[sb].[DialogPool]`, `[sb].[Subscriptions]`, and `[sb].[DelayedRetryState]` are 100% persisted in SQL Server:
  - **In-flight receives** automatically roll back on TCP disconnect and are redelivered immediately.
  - **Pooled dialogs** stored in `[sb].[DialogPool]` are reloaded on restart (after validating their handles remain in `SO`/`CO` state via `sys.conversation_endpoints`).
  - **Delayed retries** fire automatically via SQL Server's persisted `DialogTimer`s as soon as the retry worker reconnects.
  - **Orphaned per-instance reply queues** from crashed instances are identifiable by `q_reply_*` naming and stale heartbeat/age, and can be swept on startup (opt-in) or via `servicebroker-cli`.

---

## 8. Logging & Diagnostic Events

Every error condition emits a deterministic `EventId` in structured logs (see [10 - Security](10-security.md) for redaction rules):

| EventId | Level | Name | Trigger |
| :--- | :--- | :--- | :--- |
| `1001` | Information | `BusStarted` | Host started; lists provisioned endpoints and worker counts. |
| `2001` | Warning | `ImmediateRetryScheduled` | Consumer failed; savepoint rolled back; immediate retry attempt `N`. |
| `2002` | Warning | `DelayedRedeliveryScheduled` | Message scheduled via `DialogTimer` for delay `D`. |
| `3001` | Error | `MessageDeadLettered` | Message moved to native DLQ with `DeadLetterReason`. |
| `3002` | Error | `ServiceBrokerDialogError` | Received `Error` system message with SQL error code & description. |
| `4001` | Warning | `WorkerTransientOutage` | Worker lost SQL connection; entering exponential backoff. |
| `4002` | Information | `WorkerRecovered` | Worker reconnected after outage. |
| `5001` | Critical | `QueueDisabledDetected` | SQL Server disabled queue (`is_receive_enabled = 0` / error `9617`). |
| `5002` | Critical | `PoisonMessageQuarantined` | `PoisonMessageGuard` quarantined message after repeated rollbacks. |
