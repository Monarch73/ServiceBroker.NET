# 09 - Concurrency and Performance

**Document ID:** `SPEC-09`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Consumer concurrency architecture, multi-instance scale-out, RECEIVE batching, SQL connection pool management, transaction duration discipline, queue activation strategy, backpressure, and performance testing methodology.

---

## 1. Concurrency Model & Service Broker Conversation Group Locking

In SQL Server Service Broker, **concurrency is governed by Conversation Groups**, not merely by the number of .NET threads calling `RECEIVE`.

```mermaid
flowchart LR
    subgraph Producers["Producers (Send / Publish)"]
        P1["Producer Thread A"]
        P2["Producer Thread B"]
    end

    subgraph Pool["Dialog Pool (N = 16 Slots -> 16 Conversation Groups)"]
        S0["Slot 0 (CG-0)"]
        S1["Slot 1 (CG-1)"]
        S2["Slot 2 (CG-2)"]
        SN["Slot 15 (CG-15)"]
    end

    subgraph Queue["Native Queue [sb].[q_orders]"]
        Q["Single Physical Queue Table<br/>(Indexed by priority, queuing_order, conversation_group_id)"]
    end

    subgraph Workers["Competing Workers (Instance 1 &amp; Instance 2)"]
        W1["Worker 1 -> locks CG-0"]
        W2["Worker 2 -> locks CG-1"]
        W3["Worker 3 -> locks CG-2"]
        W4["Worker 4 -> locks CG-15"]
    end

    P1 --> S0 & S1
    P2 --> S2 & SN
    S0 & S1 & S2 & SN --> Q
    Q --> W1 & W2 & W3 & W4
```

### Key Concurrency & Conversation Group Partitioning Rules
1. **Avoiding Conversation Group Lock Serialization:** Because SQL Server places an exclusive lock on the entire `conversation_group_id` during `RECEIVE`, routing all messages over 1 dialog (or linking dialogs with `RELATED_CONVERSATION_GROUP`) serializes all workers onto a single active thread—even when `ConcurrencyLimit = 8`! ServiceBroker.NET prevents lock serialization by partitioning every endpoint's `DialogPool` into `N = DialogPoolSize` independent dialogs (each assigned a distinct `conversation_group_id` by SQL Server).
2. **Unordered vs. Key-Partitioned Concurrency:**
   - **Unordered (`PartitionKey == null`):** Sends distribute evenly across slots `0 .. DialogPoolSize - 1` (round-robin / thread-local random), unlocking up to `DialogPoolSize` parallel `RECEIVE` consumers with zero lock contention.
   - **Key-Partitioned (`PartitionKey != null`):** Hashes deterministically via `XxHash32(PartitionKey) % DialogPoolSize`. High-cardinality keys (`OrderId`, `CustomerId`) spread across all conversation groups for high parallelism while preserving strict per-key FIFO ordering. Low-cardinality or hot keys intentionally serialize onto their single assigned conversation group (avoid artificial hot keys like `"default"` on high-throughput endpoints).
3. **Multiple Worker Instances (Horizontal Scale-Out):**
   - Deploying `K` application pods/instances each with `ConcurrencyLimit = C` creates `K * C` competing workers against the same Service Broker queue.
   - SQL Server's native conversation group lock guarantees **zero double-locking** and **zero polling coordination tables** across instances.
   - Guidance: Set `DialogPoolSize >= 2 * K * C` (up to `256`) so SQL Server always has unlocked conversation groups available for idle workers (preventing worker starvation under skewed consumer latencies).

---

## 2. `RECEIVE` Batching Strategy

### 2.1 Single-Message Mode (`ReceiveBatchSize = 1`, Default)
- Each `WAITFOR (RECEIVE TOP (1))` retrieves 1 message, processes it in a short transaction, and commits.
- **Pros:** Simplest error/ordering semantics, shortest transaction duration, ideal for typical business handlers (`5 ms – 500 ms` per message).

### 2.2 Batched Mode (`ReceiveBatchSize = N`, e.g., `10–50`)
- Executes `WAITFOR (RECEIVE TOP (@batchSize) conversation_group_id, conversation_handle, message_sequence_number, message_type_name, message_body FROM [sb].[q_endpoint]), TIMEOUT @timeoutMs`.
- SQL Server returns **1 to `N` messages belonging to the SAME locked conversation group** in a single network round-trip.
- **Pros:** Amortizes SQL round-trip and transaction log flush (`WRITELOG`) overhead across `N` messages—delivering `3x–5x` higher throughput for fast handlers (`< 2 ms` per message).
- **Guardrails:**
  - Max recommended `ReceiveBatchSize` is `100` (hard upper bound `1,000`).
  - System messages (`EndDialog`, `Error`) mixed into a batch are handled cleanly inline alongside application messages within the same conversation group.
  - Because all messages in the batch share one outer SQL transaction, avoid large `ReceiveBatchSize` when individual consumer handlers perform slow external HTTP calls.

### 2.3 Why Not `GET CONVERSATION GROUP` + Inner `WHILE` Loop?
For external `.NET` workers, using `WAITFOR (RECEIVE TOP (@batchSize))` directly in one SQL command saves an extra network round-trip per batch compared to calling `GET CONVERSATION GROUP` followed by a second `RECEIVE` round-trip, while SQL Server natively guarantees all rows returned by a single `RECEIVE` belong to a single locked conversation group!

---

## 3. Database Connection Management

### 3.1 Connection Budget Calculation
Every active receive worker holds **1 dedicated open `SqlConnection`** for the duration of its `WAITFOR (RECEIVE)` and message transaction:

```text
DedicatedWorkerConnections =
    SUM(endpoint.ConcurrencyLimit for all receive endpoints)
  + 1 (Bus initiator EndDialog/Error cleaner loop)
  + (DelayedRetriesEnabled ? 1 : 0)
  + (RequestResponseEnabled ? 1 : 0)
```

Producers (`IBus.PublishAsync` / `ISendEndpoint.SendAsync`) borrow pooled connections transiently for the duration of `SEND` (typically `< 2 ms`), except when reusing a caller's existing `SqlConnection` via `ITransactionalBus`.

### 3.2 Connection Pool Safeguards
- Default ADO.NET `Max Pool Size` is `100`.
- At startup, `ServiceBrokerHostedService` inspects `SqlConnectionStringBuilder.MaxPoolSize`:
  - If `DedicatedWorkerConnections >= MaxPoolSize`: throw `ServiceBrokerConfigurationException` (guaranteed pool starvation!).
  - If `DedicatedWorkerConnections > MaxPoolSize * 0.7`: log a `Warning` recommending increasing `Max Pool Size` in the connection string.
- Receive worker connections MUST NOT enable `MultipleActiveResultSets=True` (MARS) unless the user explicitly requires it; single-command sequential execution over a non-MARS connection avoids MARS overhead and savepoint restrictions (`SAVE TRANSACTION` has caveats under MARS!).
  - **Specification Constraint:** Document prominently that consumers executing SQL on `context.Database.Connection` MUST complete/dispose each `SqlDataReader` before issuing another command or calling `context.PublishAsync` on the same connection.

---

## 4. Transaction Duration Discipline

Long-running transactions on SQL Server Service Broker queues cause:
1. Prolonged Conversation Group Locks (blocking other messages in the same group).
2. Transaction log truncation delays (`log_reuse_wait_desc = ACTIVE_TRANSACTION`).
3. Lock memory consumption and potential blocking of DDL/monitoring.

### Built-In Safeguards:
- **`ReceiveWaitTimeout` (Default `5,000 ms`):** `WAITFOR (RECEIVE)` runs inside `BEGIN TRANSACTION`, so even an idle wait keeps a lightweight open transaction until timeout. Keeping `ReceiveWaitTimeout` between `2,000 ms` and `10,000 ms` ensures idle transactions commit and cycle frequently (zero log pinning, since no log records are written on an empty timeout) while keeping idle round-trips minimal (`<= 0.2/sec/worker`).
  - *Alternative optimization (implemented in Phase 5):* Only begin the SQL transaction *around* `WAITFOR (RECEIVE)`, immediately committing an empty transaction when `0` rows are returned—SQL Server does not allocate a transaction log sequence number (LSN) until a write actually occurs!
- **`CommandTimeout`:** Set strictly greater than `ReceiveWaitTimeout` (specifically: `CommandTimeout = (ReceiveWaitTimeout / 1000) + 30` seconds) so `SqlCommand` never spuriously times out a valid `WAITFOR` wait!
- **Slow Consumer Warning (`SlowConsumerWarningThreshold`, default `10 seconds`):** Logs a structured `Warning` when a single message transaction exceeds threshold, alerting developers to move long-running external I/O or excessive immediate retry delays into asynchronous patterns or delayed redelivery.

---

## 5. Queue Activation Strategy

SQL Server Service Broker supports two activation models:
1. **Internal Activation:** SQL Server automatically spawns T-SQL stored procedures (`CREATE QUEUE [sb].[q_orders] WITH ACTIVATION (PROCEDURE_NAME = [sb].[usp_process_orders], MAX_QUEUE_READERS = 4, EXECUTE AS OWNER)`).
2. **External Activation / External Workers:** External `.NET` processes execute `WAITFOR (RECEIVE)` loops against queues.

**Decision ([ADR-010](adr/ADR-010.md)):** ServiceBroker.NET uses **External `.NET` Workers (`IHostedService`)** exclusively:
- Full access to `.NET 10`, DI, EF Core, HTTP clients, OpenTelemetry, and cloud-native horizontal autoscaling (Kubernetes HPA / KEDA).
- Zero SQLCLR or T-SQL business logic lock-in.
- `WAITFOR (RECEIVE), TIMEOUT` provides event-driven push-like wakeup inside SQL Server with zero busy-polling!

---

## 6. Backpressure & Resource Management

### 6.1 Natural Pull-Based Backpressure
Because workers only call `RECEIVE` when a worker loop is free:
- If downstream consumers slow down, messages **naturally buffer durably inside SQL Server's native Service Broker queue** without growing `.NET` heap memory!
- There is **no unbounded in-memory prefetch channel** in `.NET` (avoiding memory OOM and avoiding locking messages in memory that belong to other instances).
- `ConcurrencyLimit` directly caps maximum concurrent in-flight messages per instance (`MaxInFlight = ConcurrencyLimit * ReceiveBatchSize`).

### 6.2 Memory & Allocation Discipline
- Use `ArrayPool<byte>` / `RecyclableMemoryStream` (or `ArrayBufferWriter<byte>`) for UTF-8 JSON envelope serialization to avoid Large Object Heap (LOH) churn on payloads `>= 85 KB`.
- Reuse prepared parameterized `SqlCommand` templates (without leaking connection state).
- Enforce `MaxMessageSizeBytes` (default `4 MiB`) on both send and receive sides.
- Monitor `DialogPool` memory footprint: strictly bounded to `O(ActiveEndpoints * DialogPoolSize)`.

---

## 7. Performance Testing Methodology

All performance claims (`NFR-004` through `NFR-008`) MUST be validated reproducibly using `src/ServiceBroker.Net.Benchmarks`:

### 7.1 Micro-Benchmarks (BenchmarkDotNet, No SQL Server)
- Envelope serialization & deserialization (`256 B`, `1 KB`, `16 KB`, `100 KB` payloads) — measuring latency (`ns`/`µs`) and managed allocations (`B/op`, Gen0/Gen1/Gen2).
- `MessageTypeRegistry` lookup & `PartitionKey` hashing (`XxHash32`).
- `ConsumePipeline` dispatch overhead (0, 2, 5 filters + `AsyncServiceScope`).

### 7.2 Macro-Benchmarks (Live SQL Server 2022 Container / Dedicated Instance)
Every macro-benchmark run MUST record hardware specs (CPU cores, RAM, disk IOPS), SQL Server version & recovery model (`SIMPLE` vs `FULL`), network RTT, `DialogPoolSize`, `ConcurrencyLimit`, `ReceiveBatchSize`, and payload size:

| Benchmark Scenario | Metric Captured | Target Reference |
| :--- | :--- | :--- |
| **Idle Queue Latency (p50/p95/p99)** | End-to-end `sentAt` -> `ConsumeAsync` entry | `NFR-004` (`p50 <= 15 ms`, `p99 <= 50 ms`) |
| **Sustained Throughput (Batch=1, Conc=8)** | Committed msg/sec over 60s steady state | `NFR-005` (`>= 500 msg/s`) |
| **Sustained Throughput (Batch=10, Conc=8)** | Committed msg/sec over 60s steady state | `NFR-005` (`>= 2,000 msg/s`) |
| **Multicast Pub/Sub (1 -> 5 Subscribers)** | Publish latency & `sys.transmission_queue` bytes vs. 5 individual `SEND`s | Verify single payload storage efficiency |
| **Horizontal Scale-Out (1 vs 2 vs 4 Hosts)** | Aggregate throughput with 10ms simulated consumer latency | `NFR-007` (`>= 2.5x` at 4 hosts) |
| **Idle Resource Utilization (60s empty queues)** | SQL Server CPU %, batch requests/sec, .NET GC collections | `NFR-008` (`< 0.5%` CPU) |
| **Soak Test (100,000 messages, Dialog Recycling ON)** | `sys.conversation_endpoints` row count, `tempdb` size, .NET Gen2 heap | `NFR-002`, `NFR-018` (flat trend) |
