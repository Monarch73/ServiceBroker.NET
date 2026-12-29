# 08 - Error Handling and Reliability

**Document ID:** `SPEC-08`
**Status:** Draft (Specification v2.0 — Client–Server Architecture)
**Scope:** Four-tier reliability architecture spanning `ServiceBroker.Net.Client` and `ServiceBroker.Net.Service`, immediate retries, native `DialogTimer` delayed redelivery, poison message defense, native DLQ routing & replay, Service Broker conversation error handling, SQL & gRPC outage recovery, and diagnostic event IDs.

---

## 1. Defense-in-Depth Reliability Model

ServiceBroker.NET structures error handling into **four ordered tiers** coordinated cleanly across `ServiceBroker.Net.Client` and `ServiceBroker.Net.Service` ([ADR-008](adr/ADR-008.md), [ADR-011](adr/ADR-011.md)), keeping SQL Server rollbacks at `0` for all normal application exceptions while guaranteeing zero message loss:

```mermaid
flowchart TD
    Msg["Service: Message Received (SQL RECEIVE tx + Savepoint open)<br/>Streamed over gRPC to Client"] --> Deser{"Valid Envelope &amp; Payload?"}
    Deser -- No --> DLQ["Tier 4 (Service): Native DLQ Service<br/>(reason: DeserializationFailed)"]
    Deser -- Yes --> Exp{"Expired (ExpiresAt &lt; Now)?"}
    Exp -- Yes --> ExpPol["ExpiredMessagePolicy<br/>(Discard or DLQ)"]
    Exp -- No --> T1["Tier 1 (Client): Immediate In-Process Retries<br/>(Discards buffered downstream msgs; heartbeat extends lease)"]
    T1 -- "Success -> gRPC ACK" --> Commit["Service: Execute Atomic Downstream SENDs + COMMIT"]
    T1 -- "Exhausted &amp; Delayed Configured -> gRPC NACK(Delayed)" --> T2["Tier 2 (Service): Delayed Redelivery<br/>(Savepoint rollback -> DelayedRetryState + BEGIN CONVERSATION TIMER -> COMMIT)"]
    T1 -- "Non-Retryable / Exhausted -> gRPC NACK(DLQ)" --> DLQ
    T2 -- "Timer Fires on [sb].[q_retry]" --> Requeue["Service: Re-SEND to Target Service<br/>(sb-redelivery-count++)"]
    Requeue --> Msg
    DLQ --> Commit
    T1 -. "Client Crash / gRPC Drop / Lease Expiry / SQL XACT_STATE() = -1" .-> T3["Tier 3 (Service): Poison Message Guard<br/>(Full Rollback -> Track by Handle+Seq -> Quarantine at 3 &lt; 5 -> Native SQL POISON_MESSAGE_HANDLING safety net)"]
```

---

## 2. Tier 1: Immediate (In-Process) Retry Policies (`ServiceBroker.Net.Client`)

Immediate retries handle brief transient failures (transient HTTP 503, brief downstream lock contention) inside `ServiceBroker.Net.Client` without paying the round-trip cost of re-enqueuing a message in SQL Server.

### 2.1 Supported Retry Policies
- `None()`: Zero retries.
- `Immediate(int retryLimit)`: Retry immediately with zero delay.
- `Interval(int retryLimit, TimeSpan interval)`: Fixed delay between attempts.
- `Intervals(params ReadOnlySpan<TimeSpan> intervals)`: Explicit sequence of delays (e.g., `100ms, 500ms, 2s`).
- `Exponential(int retryLimit, TimeSpan minInterval, TimeSpan maxInterval, TimeSpan? delta = null, bool useJitter = true)`: Exponential backoff with full jitter to avoid thundering herds.

### 2.2 Exception Filtering
- `Handle<TException>(Func<TException, bool>? predicate = null)`: Allowlist of retryable exceptions.
- `Ignore<TException>(Func<TException, bool>? predicate = null)`: Denylist of terminal exceptions (e.g., `ArgumentException`, `ValidationException`, `JsonException`) that bypass retries immediately.
- Default behavior when neither is specified: retry all non-fatal exceptions except `MessageSerializationException` and `OperationCanceledException` (when host shutdown token is signaled).

### 2.3 Delivery Lease & Transaction Duration Guard
Because `ServiceBroker.Net.Service` holds the outer SQL `RECEIVE` transaction (and Conversation Group Lock) open while `Client` performs Tier 1 retries:
- Immediate retry delays SHOULD be short (milliseconds to a few seconds).
- Before each retry attempt, `Client` clears any buffered downstream `Send`/`Publish`/`Respond` commands from the failed attempt so partial messaging side effects never leak.
- `Client` configuration validation emits a startup warning if the sum of immediate retry delays exceeds `30 seconds` (recommending **Tier 2 Delayed Redelivery** for longer waits to avoid holding broker SQL transactions open!).

### 2.4 Batch Consumer Reliability (`IConsumer<Batch<T>>`) & Opt-In Pipelined `RECEIVE`
When a receive endpoint binds one or more `IConsumer<Batch<TMessage>>` consumers, the client opens its stream with `ConsumeStreamInit.allow_pipelined_batch_delivery = true` (additive optional field `7`; defaults to `false`, leaving non-batch streams untouched, and requiring zero SQL schema changes — `CurrentSchemaVersion` stays `3`).

1. **Opt-In Pipelined `RECEIVE` Transaction Semantics (`EndpointReceiveWorker.ProcessPipelinedBatchAsync`):**
   - `EndpointReceiveCoordinator` validates `init.InitialCredits <= _options.MaxClientCreditsPerStream` up front (throwing `ServiceBrokerConfigurationException` -> gRPC `InvalidArgument` rather than deadlocking silently).
   - For a `RECEIVE TOP (@N)` batch with `batch.Count > 1`, `Service` handles system messages and Tier 3 poison quarantines first, pipelines `SendDeliveryAsync` for every application message immediately without blocking on message #0's ACK, and returns unused credits (`acquiredCredits - deliveredAppMessages`) immediately to `CreditWindow`.
   - As settlements arrive, `Service` processes items in order, creating **`SAVE TRANSACTION sb_msg_i`** right before settling item `i`.
   - If any item returns `RollbackOuterTransaction == true` (for example, client disconnect mid-batch, stream abort, or delivery lease expiry), all remaining pending items are cleaned up and the **entire outer SQL transaction rolls back** with **zero committed message loss**.
2. **Delivery Lease Heartbeating:** `DeliveryExecutionCoordinator` records the initial lease expiry and starts `DeliveryLeaseHeartbeater` **before** pre-batch validation and **before** entering `BatchDeliveryCollector`. Heartbeats continue extending every buffered item's lease until right before settlement or on abrupt stream abort.
3. **Pre-Batch Per-Item Isolation (`PrepareBatchCandidateAsync`):** Envelope/payload deserialization failures (`DeserializationFailed`), expired TTLs (`ExpiredMessagePolicy`), unhandled message types (`UnhandledMessagePolicy`), and `ExpectsResponse == true` RPC deliveries (rejected with `RequestFault` / `NotSupportedException`) settle immediately per item and replenish 1 credit without poisoning or delaying healthy items in the batch.
4. **Tier 1 Retry & Per-Item Tier 2/4 Terminal Settlement:**
   - Throwing inside `IConsumer<Batch<TMessage>>` clears **all** item outgoing buffers (including batch-level calls attached to the last item's `DeliveryAck`), increments `retryAttempt`, logs Client `EventId 8002` (`BatchImmediateRetryScheduled`), and retries the exact same batch items in a fresh `AsyncServiceScope`.
   - On terminal failure, every item settles individually according to its own `RedeliveryAttempt` (Tier 2 `DelayedRedelivery` or Tier 4 `DeadLetter`), emitting atomic per-item `Fault<TMessage>` events when `PublishFaults == true` (preserving all 5 layers of fault-of-fault suppression and oversized fallback).
5. **Kill Switch Batch Credit Accounting:** `KillSwitchCoordinator.RecordBatchOutcomeAndGetCreditsToGrant(deliveryIds, outcome)` records **1** logical outcome per batch invocation while holding or restoring all `N` (`deliveryIds.Count`) stream credits accurately with zero credit leaks.
6. **Abrupt Disconnect vs. Graceful Shutdown:** Graceful shutdown (`StopAsync` / `DrainRequest` / `ServerDraining`) flushes buffered partial batches with `BatchCompletionMode.Shutdown` and settles before `CompleteRequestsAsync`. Abrupt gRPC stream disconnect immediately cancels timers/heartbeats and discards buffered items without sending stale settlements on the reconnected stream.

---

## 3. Tier 2: Delayed Redelivery (Native `BEGIN CONVERSATION TIMER` in `ServiceBroker.Net.Service`)

For longer backoff windows (10 seconds, 1 minute, 15 minutes, 1 hour) where holding a SQL transaction open is unacceptable:

1. **Scheduling (Triggered by `Client` `NACK(DelayedRedelivery)`):**
   - `ServiceBroker.Net.Service` rolls back savepoint `sb_msg_i`.
   - Clones the envelope with `headers["sb-redelivery-count"] = (current + 1).ToString()`, updates `headers["sb-retry-count"]`.
   - Opens a local self-dialog on `[//servicebroker.net/services/system/retry]` targeting `'CURRENT DATABASE'` (`ON CONTRACT [//servicebroker.net/v1/contracts/retry]`).
   - `INSERT`s `(ConversationHandle, TargetService, PartitionKey, EnvelopeBody, ScheduledAtUtc, DueAtUtc, AttemptNumber)` into `[sb].[DelayedRetryState]`.
   - Executes `BEGIN CONVERSATION TIMER (@timerHandle) TIMEOUT = @delaySeconds;` (minimum 1 second; integer seconds per SQL Server syntax).
   - Executes `COMMIT` on the outer receive transaction—immediately releasing the SQL connection, transaction log hold, and conversation group lock!
2. **Timer Expiration & Forwarding (`DelayedRetryWorker` inside `ServiceBroker.Net.Service`):**
   - Runs `WAITFOR (RECEIVE TOP (10) ... FROM [sb].[q_retry]), TIMEOUT 5000` (zero table polling!).
   - When `http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer` arrives for `@timerHandle`:
     - Within a single SQL transaction:
       - `DELETE FROM [sb].[DelayedRetryState] OUTPUT DELETED.* WHERE ConversationHandle = @timerHandle`.
       - Acquire an active dialog handle for `TargetService` (preserving `PartitionKey`).
       - `SEND ON CONVERSATION (@targetHandle) MESSAGE TYPE [//servicebroker.net/v1/messages/envelope] (@EnvelopeBody)`.
       - `END CONVERSATION @timerHandle;` (and handle the resulting `EndDialog` cleanly on `[sb].[q_retry]`).
       - `COMMIT TRANSACTION`.
   - **Crash Safety:** Scheduled delayed retries survive restarts of BOTH `ServiceBroker.Net.Client` and `ServiceBroker.Net.Service` because timers and state rows reside durably inside SQL Server.

---

## 4. Tier 3: Native `POISON_MESSAGE_HANDLING` vs. `Service` Poison Defense

### 4.1 Native SQL Server `POISON_MESSAGE_HANDLING` Reality
SQL Server Service Broker ships with built-in poison message detection (`POISON_MESSAGE_HANDLING (STATUS = ON)`):
- Whenever transactions containing `RECEIVE` on a queue roll back **5 consecutive times** at the queue level (across all workers and service replicas combined), SQL Server automatically sets `STATUS = OFF` (`is_receive_enabled = 0`) on the **entire queue**, halting ALL healthy messages until `ALTER QUEUE [sb].[q_orders] WITH STATUS = ON` is run.

### 4.2 Side-by-Side: Native `POISON_MESSAGE_HANDLING` vs. ServiceBroker.NET Managed Defense

| Dimension | Native `POISON_MESSAGE_HANDLING (STATUS = ON)` | ServiceBroker.NET Managed Retries, Guard & Native DLQ |
| :--- | :--- | :--- |
| **Trigger** | 5 consecutive outer `RECEIVE` SQL rollbacks on the queue (across all replicas) | Client `NACK` (retry/DLQ), deserialization failure, savepoint-isolated `MessageTooLargeException`, or `PoisonMessageGuard` rollback count `>= 3` (covering doomed SQL tx AND repeated client crashes/lease timeouts!) |
| **Counter Tracking** | Opaque SQL Server per-queue consecutive rollback counter | Explicit per-message counters: `RetryAttempt`, `sb-redelivery-count`, and `(Handle, Seq)` rollback tracker in `Service` |
| **Blast Radius** | **Entire queue disabled** (`is_receive_enabled = 0`) | **Single message isolated** to `[sb].[q_{endpoint}_dlq]`; queue stays `ON` and healthy messages continue |
| **Crash-Loop Immunity (`SIGKILL`/OOM)** | **Yes** — survives even `Service` process crashes inside SQL Server | Protects against repeated `Client` crashes (since `Service` stays alive and tracks `PoisonMessageGuard`!). Does **not** survive repeated `Service` process crashes (in-memory counter resets). |
| **Role in ServiceBroker.NET** | **`OFF` by default on endpoint queues** (opt-in `true`); **`ON` on DLQ & system queues** | **Primary error-handling path** — keeps SQL rollback count at `0` for all normal exceptions |

### 4.3 Layered Poison Defense (Inside `ServiceBroker.Net.Service`)
1. **Layer A — Savepoint Isolation & Explicit `NACK`:** Normal consumer exceptions never roll back the outer SQL `RECEIVE` transaction; `Client` sends `NACK(DelayedRedelivery | DeadLetter | Fault)` and `Service` rolls back only `SAVE TRANSACTION sb_msg_i`, routes cleanly, and **`COMMIT`s** (`0` SQL rollbacks). Similarly, deterministic `MessageTooLargeException` errors during batch settlement roll back only the `sb_batch_plan` savepoint, strip the failing message's operations and post-commit callbacks, quarantine that message to DLQ, and commit the healthy messages in the same transaction.
2. **Layer B — In-Process `PoisonMessageGuard` (Catches Client Crash-Loops, Lease Timeouts & `XACT_STATE() = -1`):**
   - Tracks consecutive outer rollbacks keyed by `(ConversationHandle, MessageSequenceNumber)` in a bounded in-memory LRU cache (`MaxEntries = 10,000`) inside `ServiceBroker.Net.Service`.
   - Crucially, if a poison message causes a **`Client` process to crash (`SIGKILL` / OOM)** repeatedly, `ServiceBroker.Net.Service` remains alive, counts each stream-abort rollback, and at `PoisonRollbackThreshold` (default **`3`**, strictly `< 5`!) immediately quarantines the raw message to `[sb].[q_{endpoint}_dlq]` (`reason: "PoisonMessageQuarantined"`) and `COMMIT`s on the next `RECEIVE` **before** dispatching it to any client again.
   - **Deadlocks (`1205`):** Transient SQL deadlocks increment a separate deadlock counter (default limit `4` before quarantine) with randomized backoff (`50ms–500ms`) so transient deadlocks don't prematurely dead-letter valid messages.
3. **Layer C — Native `POISON_MESSAGE_HANDLING` (DLQ/System Safety Net & Endpoint Opt-In):**
   - Endpoint queues default to `POISON_MESSAGE_HANDLING (STATUS = OFF)` (`EnableNativePoisonMessageHandling = false`) so multi-replica deployments (e.g., Helm default `replicaCount: 2`) and high-concurrency receive workers do not trip a queue-wide shutdown before `PoisonMessageGuard` quarantines a bad message or hanging consumer.
   - **Service-process crash-loop trade-off:** Because `PoisonMessageGuard` counts are in-memory per replica, if a message crashes `ServiceBroker.Net.Service` itself repeatedly, SQL Server no longer disables an endpoint queue by default. Operators can monitor process restart loops or opt into `EnableNativePoisonMessageHandling = true` on endpoints where halting the queue is preferred.
   - All DLQ queues (`q_*_dlq`) and system queues (`q_<broker>_bus`, `q_retry`, `q_scheduler`, `q_tsql_initiator`, `q_reply_*`) keep `POISON_MESSAGE_HANDLING (STATUS = ON)`.
   - `Service` monitors SQL error `9617` and `sys.service_queues.is_receive_enabled = 0`: logs Critical alert (`EventId = 5001`), increments `servicebroker.queue.disabled`, highlights the disabled queue prominently in the **Monitoring WebUI**, and transitions `/health/ready` to **`Unhealthy`**.

---

## 5. Tier 4: Native Dead-Letter Queue (DLQ) Strategy

- Every receive endpoint `{endpoint}` has a paired native Service Broker queue `[sb].[q_{endpoint}_dlq]` and service `//servicebroker.net/services/{endpoint}/dlq`.
- `DeadLetterReason` values: `RetryExhausted`, `NonRetryableException`, `DeserializationFailed`, `UnhandledMessageType`, `MessageExpired`, `PoisonMessageQuarantined`.
- **DLQ Dialog Pool:** Maintained per endpoint inside `ServiceBroker.Net.Service` (lazily initialized on an autonomous connection so it never conflicts with the active receive transaction).
- **Custom Error Routing (`DeadLetterEndpoint`):**
  - Endpoints can declare an optional `DeadLetterEndpoint` on `EndpointTopologyDefinition` (`SqlServerTransportOptions.Endpoints`) or `EndpointRoutingOptions` (`SqlServerTransportOptions.EndpointRoutes`, including dynamically registered client endpoints).
  - `DeadLetterRouter.SendToDeadLetterAsync` redirects terminal dead-letters to the target endpoint's **paired native DLQ service** (`//prefix/services/{deadLetterEndpoint}/dlq`, `DlqContractUri`, `DlqMessageTypeUri`), preserving `DeadLetterEnvelope.OriginalEndpoint` and `OriginalService`, attributing metrics to the originating endpoint, and emitting `EventId 3003` (`MessageDeadLetteredToCustomEndpoint`). If the configured custom `DeadLetterEndpoint` no longer exists (`EndpointNotFoundException`), `DeadLetterRouter` and `MessageSettlementProcessor` fall back to the originating endpoint's own native DLQ (or skip cleanly for a DLQ-less temporary endpoint), logging `EventId 3007` plus `EventId 3001` (not `3003`). If a consumer's settlement fails with `EndpointNotFoundException` (or `MessageTooLargeException`), `EndpointReceiveWorker` rolls back to the batch-plan savepoint, isolates and quarantines only the failing message to its DLQ (preserving healthy messages in the same batch with zero outage backoff). For `EndpointNotFoundException` with a missing `TargetServiceUri`, all other owners in the same receive batch that have a planned `Send` (never `Publish`, since publishes skip missing subscribers) to that same target URI are quarantined in the same savepoint rollback round. If a `Fault<T>` event cannot be routed because `AlternateEndpoint` is missing, it is skipped cleanly with `EventId 1016` so the original exception is dead-lettered accurately. For the EF Core Transactional Outbox, mixed-endpoint `Send` chunks remain merged in a single batch; only when a mixed chunk fails with `EndpointNotFoundException` does `OutboxDeliveryService` split it by endpoint to deliver healthy endpoints without blocking them. Likewise, when a non-scheduled multi-event `Publish` chunk fails with `EndpointNotFoundException` (for example, an unroutable event whose configured `AlternateEndpoint` is missing), `OutboxDeliveryService` splits that chunk into singletons so healthy events still deliver without adding `Publish` entries to the missing-endpoint set. If a `DelayedRetryWorker` target endpoint is removed before firing (`EndpointNotFoundException`), it tries any surviving custom/paired DLQ and otherwise preserves the full message in `[sb].[ScheduledMessages]` (`Status = Failed`) with `EventId 2021`. `RequeueRawDeadLetterAsync` always targets the currently scanned DLQ queue and never follows `DeadLetterEndpoint`.
  - Shared `DeadLetterRoutingValidator` (`ServiceBroker.Net.Service.Configuration`) runs at both startup (`SqlServerTransportOptionsValidator`) and `TopologyModel.Build`, rejecting invalid endpoint slugs, conflicts between `Endpoints` and `EndpointRoutes`, targets missing from configured `Endpoints`, self-loops (`A -> A`), and multi-hop cycles (`A -> B -> A`, `A -> B -> C -> B`) via 3-color DFS while permitting valid non-cyclic chains (`A -> B -> C`).
- **Selective DLQ Inspection, Replay & Purge (`ADR-012`):**
  - DLQ queues are **not** consumed automatically by default.
  - Operators inspect metadata (or opt-in payloads), replay messages, or purge DLQs via **`ServiceBroker.Net.Service`'s Monitoring WebUI** or **Management REST API** (`GET /api/v1/endpoints/{name}/dlq`, `POST .../dlq/replay`, `DELETE .../dlq`)—or via `TestBench` MCP/REST in test environments.
  - **Filtering & Corrupt Entries:** `DeadLetterEntryFilter` applies logical `AND` across optional `MessageType` (case-insensitive primary or polymorphic `MessageTypes` URN), `Reason`, `OlderThanUtc` (`<=`), `NewerThanUtc` (`>=`), `OriginalEndpoint` (case-insensitive), and explicit selections (`MessageIds`, plus `QueueEntryKeys` unioned via `OR` on Purge so corrupt/unparseable rows without a `MessageId` can be targeted alongside valid rows). Raw non-JSON corrupt entries also match `Reason = DeserializationFailed`.
  - **Bounded Scans:** `ManagementOptions.MaxDeadLetterScanCount` (default `5000`) and `ManagementOptions.MaxDeadLetterScanBytes` (default `67108864`, `64 MiB`) bound memory and I/O for Peek, Replay, and Purge; `SqlDeadLetterQueueStore.PeekAsync` streams and discards non-matching rows before buffering matched entries and reports `ScannedCount` and `HasMore`.
  - **Pre-Flight Short-Circuit & Missing-Target Isolation (`POISON_MESSAGE_HANDLING` Safety):** Because every native DLQ queue runs with `POISON_MESSAGE_HANDLING (STATUS = ON)`, Replay and filtered Purge perform a single non-destructive read-only pre-flight `PeekAsync` before opening a `RECEIVE` transaction. When zero entries match (including Replay on an all-corrupt DLQ), the operation returns immediately without executing `RECEIVE`. For Replay without an explicit `TargetEndpoint`, that same pre-flight scan counts unparseable entries and collects distinct destination URIs, checking each once via `ServiceExistsAsync` before opening `RECEIVE`: entries targeting missing services are left untouched in the DLQ and reported via `skippedMissingTargetCount` and `missingTargetEndpoints`, while if all matching targets are missing the call throws `EndpointNotFoundException` (`404 Not Found`) without calling `RECEIVE`. When an explicit `TargetEndpoint` is specified, SQL existence is always verified (even if the endpoint is present in the topology model), returning `404 Not Found` if dropped in SQL or `400 Bad Request` if absent from both topology and SQL. If a permanent error (`EndpointNotFoundException`, `MessageTooLargeException`, `MessageSerializationException`) still occurs after `RECEIVE` (for example, a TOCTOU endpoint drop or replay headers pushing a message past `MaxMessageSizeBytes`), Replay rolls back to savepoint `sb_dlq_replay`, requeues all received entries in FIFO order, commits so SQL Server never counts a rollback toward disabling `[sb].[q_{endpoint}_dlq]`, and reports the error (`404` for missing endpoints, `400` for size/serialization errors). Concurrent zero-match races inside the write transaction explicitly roll back.
  - **Atomic Replay Semantics & `sb-dlq-replay-count`:** On replay, `Service` resolves the destination via `request.TargetEndpoint` > `DeadLetterEnvelope.OriginalEndpoint` > the DLQ's own endpoint (always verifying any explicit `TargetEndpoint` against SQL `sys.services` via `ServiceExistsAsync` before opening `RECEIVE`), strips fault headers (preserving `sb-original-message-id` and `sb-original-endpoint`), resets `sb-redelivery-count = "0"`, sets `sb-replayed-at`, increments `sb-dlq-replay-count` (`ServiceBrokerHeaders.DeadLetterReplayCount`: `"1"`, `"2"`, ...), and executes `RECEIVE`, target `SEND`, and verbatim FIFO re-enqueue of non-matching/corrupt/missing-target entries inside **one single SQL transaction** (batch size `64`, terminating only when `batch.Count == 0` or budgets/limits are reached).

### 5.1 Automatic `Fault<T>` Event Publishing (Atomic DLQ + Multicast Commit)

When `ServiceBrokerClientOptions.PublishFaults` (or the per-endpoint / `ConsumerDefinition<TConsumer>` override, with precedence `Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`) resolves to `true`, `ServiceBroker.Net.Client` builds a sanitized `Fault<TMessage>` envelope on terminal `DeadLetter` failures and attaches it to the additive Protobuf field `DeliveryNack.fault_publishes = 11` (`repeated OutgoingMessage`).

1. **Atomic Single-Transaction Commit:** Inside `MessageSettlementProcessor.ProcessDeadLetterAsync`, `ServiceBroker.Net.Service` validates `fault_publishes`, authorizes the caller, rolls back savepoint `sb_msg_i`, writes the `DeadLetterEnvelope` to native DLQ via `_deadLetterRouter.SendToDeadLetterAsync(...)`, and multicasts the `Fault<TMessage>` event via `_dispatcher.PublishOnTransactionAsync(...)` on the **exact same SQL `RECEIVE` transaction**. If the transaction rolls back, neither the DLQ write nor the fault event commits.
2. **Deterministic Fault URNs:** `DefaultMessageTypeNameFormatter.FormatFaultUrn` formats derived fault URNs as `urn:fault:{innerUrn}` (truncating with a deterministic 32-character lowercase SHA-256 hex suffix when exceeding `256` characters) and appends catch-all `Fault.MessageTypeUrn` (`"urn:message:servicebroker.net:fault:v1"`).
3. **Defense-in-Depth Validation & ACL Security (Pre-Savepoint):**
   - **Layer 1 (Always Enforced):** Before savepoint rollback or DLQ write, `MessageSettlementProcessor` rejects `DeliveryNack.fault_publishes` (rolling back cleanly without writing DLQ or recording a poison strike, logging `EventId 3005` `FaultPublishValidationRejected`) if:
     - any item is empty or exceeds `MaxMessageSizeBytes`, or aggregate size exceeds `MaxBatchPayloadBytes`,
     - `parsedEnvelope` is `null` or is itself a fault envelope,
     - any item fails envelope deserialization, lacks `sb-message-kind = "fault"`, or carries any URN outside the **exact derived fault URN set of `parsedEnvelope`** (`{ FormatFaultUrn(u) | u in parsedEnvelope.MessageTypes } ∪ { Fault.MessageTypeUrn }`).
   - **Layer 2 (Feature #04 ACL Integration):** When `GrpcSecurityOptions.Mode != None`, `IBrokerAuthorizer.AuthorizeFaultPublish` evaluates `GrpcSecurityOptions.ImplicitFaultPublishForConsumers`:
     - **`true` (default):** Permits validated fault publishes for principals holding `AllowConsume` on the endpoint (safe because Layer 1 binds every URN strictly to `parsedEnvelope`).
     - **`false`:** Enforces explicit `AllowPublish` ACLs on every URN in the emitted fault hierarchy; denial throws `BrokerAuthorizationException` (`PermissionDenied`) and rolls back cleanly with zero poison strike.
4. **5-Layer `Fault<Fault<T>>` Loop Suppression:**
   1. `DefaultMessageTypeNameFormatter` / `MessageTypeRegistry` reject `Fault<Fault>`, `Fault<Fault<T>>`, and non-fault types spoofing `urn:fault:` at startup (`ServiceBrokerConfigurationException`).
   2. `FaultEventFactory` suppresses when the payload CLR type is `Fault` or assignable to `Fault`.
   3. `FaultEventFactory` suppresses when `envelope.MessageType` or any entry in `envelope.MessageTypes` matches `IsFaultUrn(...)`.
   4. `FaultEventFactory` suppresses when `sb-message-kind == "fault"`.
   5. `MessageSettlementProcessor` rejects any `DeliveryNack.fault_publishes` when `parsedEnvelope` is itself a fault envelope.
5. **Non-Emission Boundaries:** `Fault<TMessage>` is **not** emitted for:
   - Request/Response RPC faults (`IRequestClient<T>` receives `RequestFaultPayload` directly on the dialog without dead-lettering),
   - envelope or payload deserialization failures (where `TMessage` cannot be materialized),
   - expired messages (`ExpiredMessagePolicy`),
   - unhandled messages (`UnhandledMessagePolicy`),
   - Tier 3 `PoisonMessageGuard` server-side quarantine (crash-loop where no client `DeliveryNack` was sent), or
   - host-shutdown cancellations.
6. **Size & Serialization Fallback:** If building or serializing `Fault<TMessage>` throws `MessageTooLargeException`, `MessageSerializationException`, or `ServiceBrokerConfigurationException`, `FaultEventFactory` logs `Client` `EventId 6002` (`FaultEventBuildFailed`), invokes `IPublishObserver.PublishFaultAsync`, and falls back cleanly to a DLQ-only `DeliveryNack` (never poison-looping the message).
7. **Redaction:** `FaultExceptionInfo.StackTrace` is `null` unless `ServiceBrokerClientOptions.IncludeStackTraceInDeadLetters == true`. Both `Message` (truncated to `2048` chars) and `StackTrace` are scrubbed via `SensitiveDataRedactor.ScrubSecrets`, and exception chains flatten up to depth `16`.

---

## 6. Service Broker Conversation Errors & Dialog Termination (`ServiceBroker.Net.Service`)

Service Broker emits protocol-level errors (`http://schemas.microsoft.com/SQL/ServiceBroker/Error`) with XML payload `<Error><Code>...</Code><Description>...</Description></Error>`:

1. **Bus Initiator Queue (`[sb].[q_{service}_bus]`):** Parse XML safely (`DtdProcessing.Prohibit`, `XmlResolver = null`), log `EventId 3002`, increment `servicebroker.dialog.errors`, invalidate the broken slot in `DialogPoolManager`, execute `END CONVERSATION @handle;`, and commit.
2. **Receive Endpoint Queues (`[sb].[q_{endpoint}]`):** Parse XML safely, log `Error`, emit metric, execute `END CONVERSATION @handle;`, and commit (never forwarded to `Client`).
3. **Service Replica Reply Queue (`[sb].[q_reply_{instanceId}]`):** Parse XML safely, fail pending `TaskCompletionSource` with `ServiceBrokerException` (or `RequestTimeoutException` for error `-8494`), execute `END CONVERSATION @handle;`, and commit.
4. **`EndDialog` (`http://schemas.microsoft.com/SQL/ServiceBroker/EndDialog`):** Execute `END CONVERSATION @handle;` and commit on every queue (notifying `DialogPoolManager` if pooled).

---

## 7. Recovery After Database & Broker Outages

### 7.1 SQL Server Outage Recovery (Inside `ServiceBroker.Net.Service`)
- Transient `SqlException.Number` classification (plus any `SqlException` / `SqlError` with `Class >= 20`):
  - Connection / network / DNS / failover / killed session (Windows & Linux): `-2`, `-1`, `0`, `2`, `20`, `40`, `53`, `64`, `121`, `233`, `258`, `596`, `1225`, `1231`, `1232`, `10051`, `10053`, `10054`, `10060`, `10061`, `10064`, `10065`, `11001`, `11002`, `11004`, `18401`, `40197`, `40501`, `40613`, `49918`, `49919`, `49920`.
  - Availability Group / Recovery: `921`, `924`, `926`, `952`, `3906`, `40540`, `40544`.
  - Deadlock: `1205` (short jittered backoff `50ms–500ms`).
- **Startup 3-group classification & single-flight coordination:**
  - `TransientConnection` (above + `InvalidOperationException` pool timeouts): retry indefinitely with exponential backoff.
  - `AmbiguousLogin` (`4060`, `4064`, `18456`) and TLS/certificate validation errors (`-2146893019`, `-2146893022`, `-2146893016`, `CERT_E_*`, etc., checked before the `Class >= 20` rule): retry up to `SqlStartupLoginRetryTimeout` (default `60s`; reset if a `TransientConnection` occurs in between), then fail the host with a secret-scrubbed `ServiceBrokerConfigurationException`.
  - `Permanent` (configuration, topology validation, schema version, broker disabled, unsupported engine, permission errors `229`/`297`/`300`, `ObjectDisposedException`): fail immediately.
  - `SqlConnectionFactory` preserves the exact connection string (keeping ADO.NET pool identity unchanged) and calls `SqlConnection.ClearPool` on transient/ambiguous-login/TLS failures during `OpenAsync` to bypass SqlClient's 5–60 s Pool Blocking Period. Startup connection backoff is capped at `5 seconds` (even when `SqlReconnectMaxDelay` is higher) and waiting workers wake as soon as topology initialization finishes.
  - `ReplyEndpointManager` attaches static `ReplyEndpointName` in the background (`BackgroundService`) so Kestrel starts and `/health/live` returns `200 OK` while `/health/ready` stays `503 Unhealthy` until topology and static reply initialization complete. While startup knows SQL Server is unreachable, client gRPC calls fail fast with a neutral `StatusCode.Unavailable` message without queueing behind the initialization gate (full redacted SQL error details are logged server-side under `EventId 1029`).
  - Background workers share a single-flight coordinator keyed per `ITopologyStateProvider`, emitting one stack-trace-free Warning (`EventId 1026`) when waiting starts, Debug (`EventId 1028`) on subsequent retries, and one Information (`EventId 1027`) when SQL Server becomes ready.
- Outage Backoff Loop: dispose broken connection -> mark worker `Reconnecting` (surfaced in `/health/ready` and WebUI) -> exponential backoff with full jitter (`500ms -> 1s -> 2s -> 4s -> 8s -> 16s -> 30s cap`) -> reconnect and resume `WAITFOR (RECEIVE)` -> reset backoff to `0` on first successful call (`NFR-003`).

### 7.2 Broker Service Outage Recovery (Inside `ServiceBroker.Net.Client`)
- When `ServiceBroker.Net.Service` restarts or a gRPC HTTP/2 stream breaks (`StatusCode.Unavailable`, `Internal`, `Cancelled`, `DeadlineExceeded`):
  1. `Client` marks stream state `Reconnecting` (surfaced in `ServiceBrokerClientHealthCheck`).
  2. Waits using jittered exponential backoff (`ReconnectMinDelay = 500ms` to `ReconnectMaxDelay = 30s`).
  3. Re-invokes `RegisterEndpoint` (idempotently confirming topology & subscriptions) and reopens `ConsumeStream` with fresh credits.
  4. Resumes consumption automatically within `<= 35 seconds` (`NFR-003`) without restarting the client application.

### 7.3 Process Crash Recovery
- Because native Service Broker queues, `[sb].[DialogPool]`, `[sb].[Subscriptions]`, and `[sb].[DelayedRetryState]` reside 100% durably in SQL Server:
  - Uncommitted `RECEIVE` transactions roll back automatically on either `Client` or `Service` crash.
  - Pooled dialogs reload cleanly on `Service` restart (after verifying handles against `sys.conversation_endpoints` and `service_broker_guid`).
  - Delayed retry timers fire automatically once `Service` reconnects.

---

## 8. Logging & Diagnostic Events

Every lifecycle and error condition emits a deterministic `EventId` using compile-time `[LoggerMessage]` (`NFR-015`, redacted per `NFR-011`):

| EventId | Level | Component | Name | Trigger |
| :--- | :--- | :--- | :--- | :--- |
| `1001` | Information | Service / Client | `BusStarted` | Service or Client host started; lists endpoints and concurrency/worker config. |
| `1002` | Information | Service | `ClientStreamConnected` | Client connected and registered endpoint stream. |
| `1003` | Information | Service | `ClientStreamDisconnected` | Client disconnected cleanly or unexpectedly. |
| `1026` | Warning | Service | `BrokerStartupWaitingForSql` | Startup entered SQL Server retry loop (logged once without stack trace; includes scrubbed cause). |
| `1027` | Information | Service | `BrokerStartupSqlReady` | Startup topology initialization succeeded after waiting for SQL Server (includes elapsed seconds and attempt count). |
| `1028` | Debug | Service | `BrokerStartupRetryAttempt` | Individual subsequent startup retry attempt detail while waiting for SQL Server. |
| `1029` | Warning | Service | `GrpcSqlUnavailable` | gRPC RPC returned a neutral `Unavailable` status for a SQL outage/login/TLS error; scrubbed SQL summary logged server-side only. |
| `1030` | Warning | Service | `PublishSubscriberEndpointNotFound` | Publish skipped a missing or inaccessible subscriber (verify service exists and login has `SEND`/`VIEW DEFINITION`; rate-limited 1/min per subscriber; subscription row retained). |
| `1031` | Warning | Service | `CrossDatabasePooledDialogsPurged` | Startup cleanup removed and closed legacy/cross-DB pooled dialog(s) without `RemoteBrokerInstanceGuid`. |
| `1032` | Warning | Service | `GrpcEndpointNotFound` | gRPC or Management API call could not access an endpoint (missing service or missing `SEND`/`VIEW DEFINITION` rights); neutral `NotFound`/`404` returned to client. |
| `2001` | Warning | Client | `ImmediateRetryScheduled` | Consumer failed; buffered downstream sends cleared; immediate retry attempt `N`. |
| `2002` | Warning | Service | `DelayedRedeliveryScheduled` | Message scheduled via native `DialogTimer` for delay `D`. |
| `2003` | Warning | Service | `DeliveryLeaseExpired` | Client failed to settle or heartbeat before lease expiry; SQL tx rolled back. |
| `2021` | Error | Service | `DelayedRetryTargetEndpointNotFound` | Delayed retry target (or inaccessible SQL login) and surviving DLQ were missing; message preserved as `Failed` in `[sb].[ScheduledMessages]`. |
| `3001` | Error | Service | `MessageDeadLettered` | Message moved to native DLQ with `DeadLetterReason`. |
| `3002` | Error | Service | `ServiceBrokerDialogError` | Received SQL `Error` system message with code & description. |
| `3003` | Error | Service | `MessageDeadLetteredToCustomEndpoint` | Message redirected to a custom `DeadLetterEndpoint`'s native DLQ service with `OriginalEndpoint` preserved. |
| `3004` | Information | Service | `FaultEventPublished` | `Fault<T>` event(s) published atomically in the same SQL transaction as dead-letter settlement. |
| `3005` | Warning | Service | `FaultPublishValidationRejected` | `DeliveryNack.fault_publishes` failed pre-savepoint validation (rolled back with zero DLQ write or poison strike). |
| `3007` | Warning | Service | `DeadLetterCustomEndpointNotFoundFallback` | Custom `DeadLetterEndpoint` missing (or inaccessible to the SQL login) at dead-letter time; fell back to endpoint's own native DLQ (logging `3001`, not `3003`). |
| `4001` | Warning | Service / Client | `TransientOutageDetected` | Lost SQL connection (`Service`) or gRPC stream (`Client`); entering backoff. |
| `4002` | Information | Service / Client | `ConnectivityRecovered` | Reconnected cleanly after outage. |
| `5001` | Critical | Service | `QueueDisabledDetected` | SQL Server disabled queue (`is_receive_enabled = 0` / error `9617`). |
| `5002` | Critical | Service | `PoisonMessageQuarantined` | `PoisonMessageGuard` quarantined message after repeated rollbacks/crashes. |
| `6001` | Information | Client | `FaultEventPublished` | `Fault<T>` event(s) attached to dead-letter `DeliveryNack` settlement. |
| `6002` | Warning | Client | `FaultEventBuildFailed` | Failed to build/serialize `Fault<T>` (falling back to DLQ-only settlement). |
| `6003` | Debug | Client | `FaultOfFaultSuppressed` | Suppressed `Fault<Fault<T>>` emission for a faulted fault message. |
| `6004` | Warning | Client | `ObserverCallbackFaulted` | Lifecycle observer callback threw an isolated, secret-scrubbed exception. |
| `8001` | Debug | Client | `BatchFlushed` | Batch flushed for consumer execution (`MessageLimit`, `TimeLimit`, or `Shutdown`). |
| `8002` | Warning | Client | `BatchImmediateRetryScheduled` | Batch consumer failed; all item buffers cleared and Tier 1 immediate retry scheduled across the same batch items. |
| `8003` | Warning | Client | `BatchCreditsExceedDefaultServerLimit` | Batch endpoint `EffectiveInitialCredits` exceeds default server `MaxClientCreditsPerStream` (`256`). |
