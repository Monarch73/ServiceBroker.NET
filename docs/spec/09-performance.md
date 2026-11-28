# 09 - Concurrency and Performance

**Document ID:** `SPEC-09`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Two-tier concurrency model (SQL Server Conversation Groups inside `ServiceBroker.Net.Service` + HTTP/2 gRPC flow-control credits to `ServiceBroker.Net.Client`), multi-instance scale-out at both tiers, `RECEIVE` batching, centralized SQL connection pool discipline, transaction/lease duration discipline, backpressure, and performance testing methodology.

---

## 1. Two-Tier Concurrency & Service Broker Conversation Group Locking

In SQL Server Service Broker, **durable queue concurrency is governed by Conversation Groups**. In v2.0 ([ADR-004](adr/ADR-004.md), [ADR-011](adr/ADR-011.md)), `ServiceBroker.Net.Service` bridges SQL Server's Conversation Group Locks cleanly to connected `ServiceBroker.Net.Client` instances via credit-based gRPC streaming:

```mermaid
flowchart LR
    subgraph Producers["Client Producers (ServiceBroker.Net.Client)"]
        P1["Producer App A"]
        P2["Producer App B"]
    end

    subgraph BrokerSvc["ServiceBroker.Net.Service (1..M Replicas)"]
        Pool["Dialog Pool (N = 16 Slots -> 16 Conversation Groups)"]
        W1["SQL Worker 1 -> locks CG-0"]
        W2["SQL Worker 2 -> locks CG-1"]
        W3["SQL Worker 3 -> locks CG-2"]
        W4["SQL Worker 4 -> locks CG-15"]
    end

    subgraph Queue["SQL Server Native Queue [sb].[q_orders]"]
        Q["Single Physical Queue<br/>(Indexed by priority, queuing_order, conversation_group_id)"]
    end

    subgraph Consumers["Client Consumers (1..K Replicas, Credit Window = ConcurrencyLimit)"]
        C1["Client Instance 1<br/>(Credits: 4)"]
        C2["Client Instance 2<br/>(Credits: 4)"]
    end

    P1 & P2 -->|"gRPC Send / Publish"| Pool
    Pool -->|"16 Independent 1-to-1 Dialogs"| Q
    Q -->|"Credit-Gated WAITFOR RECEIVE"| W1 & W2 & W3 & W4
    W1 & W2 <-->|"gRPC ConsumeStream (Deliver / ACK)"| C1
    W3 & W4 <-->|"gRPC ConsumeStream (Deliver / ACK)"| C2
```

### Key Concurrency & Conversation Group Partitioning Rules
1. **Avoiding Conversation Group Lock Serialization:** Because SQL Server places an exclusive lock on the entire `conversation_group_id` during `RECEIVE`, `ServiceBroker.Net.Service` creates `N = DialogPoolSize` independent dialogs (without `RELATED_CONVERSATION_GROUP`) per `(InitiatorService, TargetService)` pair so SQL Server assigns `N` distinct `conversation_group_id`s.
2. **Unordered vs. Key-Partitioned Concurrency:**
   - **Unordered (`PartitionKey == null`):** `Service` distributes sends across slots `0 .. DialogPoolSize - 1` (round-robin / thread-local random), unlocking up to `DialogPoolSize` parallel `RECEIVE` workers with zero lock contention.
   - **Key-Partitioned (`PartitionKey != null`):** `Service` hashes deterministically via `XxHash32(PartitionKey) % DialogPoolSize`. High-cardinality keys (`OrderId`, `CustomerId`) spread across all conversation groups for high parallelism while preserving strict per-key FIFO ordering. Low-cardinality/hot keys intentionally serialize onto their single conversation group.
3. **Independent Scale-Out at Both Tiers:**
   - **Scaling `ServiceBroker.Net.Client` (1..K replicas):** Each client opens a multiplexed gRPC `ConsumeStream` advertising `ConcurrencyLimit` credits; `Service` balances deliveries across connected streams while respecting per-client credit caps.
   - **Scaling `ServiceBroker.Net.Service` (1..M replicas):** Multiple broker service replicas connect to the same SQL Server database and compete natively via SQL Server's Conversation Group Lock—zero external distributed lease table required!
   - **Sizing Rule:** Set `DialogPoolSize >= 2 * TotalConcurrentInFlightDeliveriesAcrossCluster` (up to `256`) so SQL Server always has unlocked conversation groups available for idle workers.

---

## 2. `RECEIVE` Batching Strategy

### 2.1 Single-Message Mode (`ReceiveBatchSize = 1`, Default)
- Each `WAITFOR (RECEIVE TOP (1))` retrieves 1 message, streams it to a client, awaits `ACK`/`NACK`, and commits.
- **Pros:** Simplest semantics, shortest SQL transaction/lease duration, ideal for typical business handlers (`5 ms – 500 ms` per message).

### 2.2 Batched Mode (`ReceiveBatchSize = N`, e.g., `10–50`)
- `Service` executes `WAITFOR (RECEIVE TOP (@batchSize) ... FROM [sb].[q_endpoint]), TIMEOUT @timeoutMs` when a client has at least `batchSize` credits available.
- SQL Server returns **1 to `N` messages belonging to the SAME locked conversation group** in one round-trip, which `Service` streams sequentially to that client under per-message savepoints (`sb_msg_0 .. sb_msg_{k-1}`), committing once all `k` messages settle.
- **Pros:** Amortizes SQL round-trip and transaction log flush (`WRITELOG`) overhead across `N` messages—delivering `3x–5x` higher throughput (`>= 2,000 msg/s`, `NFR-005`) for fast handlers (`< 2 ms`).
- **Guardrails:** Max recommended `ReceiveBatchSize` is `100` (hard upper bound `1,000`). Avoid large `ReceiveBatchSize` when individual handlers perform slow external HTTP calls.

---

## 3. Centralized Database Connection Management (`ServiceBroker.Net.Service`)

A major scalability advantage of v2.0 ([ADR-011](adr/ADR-011.md)) is that **`ServiceBroker.Net.Client` holds ZERO SQL Server connections**—all SQL connections are centralized and budgeted inside `ServiceBroker.Net.Service`:

### 3.1 `Service` Connection Budget Calculation
Each active SQL receive worker loop inside `ServiceBroker.Net.Service` holds **1 dedicated non-MARS `SqlConnection`**:

```text
DedicatedServiceWorkerConnections =
    ActiveSqlReceiveWorkers (capped by MaxTotalSqlReceiveWorkers, default 64)
  + 1 (Bus initiator EndDialog/Error cleaner loop)
  + 1 (DelayedRetryWorker on [sb].[q_retry])
  + 1 (ReplyEndpointManager on [sb].[q_reply_*])
```

Producer gRPC RPCs (`Send`, `SendBatch`, `Publish`, `PublishBatch`) borrow pooled connections transiently for the duration of `SEND` (`< 2 ms`) and return them immediately to ADO.NET's pool.

### 3.2 Connection Pool Safeguards (`NFR-018`)
- At startup, `ServiceBroker.Net.Service` inspects `SqlConnectionStringBuilder.MaxPoolSize` (default `100`):
  - If `MaxTotalSqlReceiveWorkers + 3 >= MaxPoolSize`: throw `ServiceBrokerConfigurationException` (guaranteed pool starvation!).
  - If `MaxTotalSqlReceiveWorkers + 3 > MaxPoolSize * 0.7`: log a startup `Warning` recommending increasing `Max Pool Size` in the SQL connection string.
- SQL receive connections MUST NOT enable `MultipleActiveResultSets=True` (MARS), avoiding MARS overhead and `SAVE TRANSACTION` caveats.
- **Zero-Client Idle Optimization (`NFR-008`):** When an endpoint has `0` connected `Client` streams (or `0` available credits), `Service` suspends SQL `WAITFOR (RECEIVE)` loops for that endpoint completely—generating **`0` SQL round-trips/sec** and releasing the SQL connection back to the pool!

---

## 4. Transaction & Delivery Lease Duration Discipline

Because `ServiceBroker.Net.Service` holds an open SQL transaction during `WAITFOR (RECEIVE)` and client processing:
- **`ReceiveWaitTimeout` (Default `5,000 ms`):** Cycles idle empty transactions every 5s (zero transaction log LSN allocated on empty timeout), keeping idle round-trips to `<= 0.2/sec/worker` (`<= 1.6/sec` across 8 active workers, `< 0.5%` SQL CPU, `NFR-008`).
- **`CommandTimeout`:** Strictly `(ReceiveWaitTimeout / 1000) + 30` seconds so `SqlCommand` never spuriously times out a valid `WAITFOR`.
- **`DeliveryLeaseTimeout` (Default `30s`) & `MaxDeliveryLeaseDuration` (Default `5 min`):** Caps how long a single client delivery can keep a SQL transaction and Conversation Group Lock open—preventing hung clients from pinning the SQL transaction log (`ACTIVE_TRANSACTION`).
- **`SlowConsumerWarningThreshold` (Default `10s`):** Logs a structured `Warning` on `Service` (and surfaces slow-consumer indicators in the Monitoring WebUI) when a delivery takes longer than threshold.

---

## 5. Queue Activation Strategy

Per [ADR-010](adr/ADR-010.md), all queues are provisioned with `is_activation_enabled = 0` (no T-SQL/SQLCLR internal activation). External `.NET 11` workers inside `ServiceBroker.Net.Service` execute event-driven `WAITFOR (RECEIVE)` and push messages over HTTP/2 gRPC to `.NET 11` `ServiceBroker.Net.Client` pods, scaling cleanly via Kubernetes HPA / KEDA independently of SQL Server CPU licenses.

---

## 6. Backpressure & Memory Discipline

### 6.1 End-to-End Credit-Based Pull Backpressure
1. Each `Client` `ConsumeStream` starts with `Credits = ConcurrencyLimit`.
2. `Service` decrements available credit before issuing a SQL `WAITFOR (RECEIVE)` and never prefetches messages into an unbounded `.NET` memory channel!
3. Only after `Client` completes `ConsumeAsync` and sends `ACK`/`NACK` does `Client` grant a replacement credit (`GrantCredits(1)`).
4. If downstream consumers slow down, messages **buffer durably inside SQL Server's native Service Broker queue** with flat memory usage in both `Client` and `Service`!

### 6.2 Allocation Discipline (`NFR-006`, `NFR-018`)
- Use `ArrayPool<byte>` / `ArrayBufferWriter<byte>` for UTF-8 JSON envelope serialization and zero-copy `UnsafeByteOperations.UnsafeWrap` into Protobuf `ByteString` to avoid LOH churn on payloads `>= 85 KB`.
- Enforce `MaxMessageSizeBytes` (default `4 MiB`) consistently at both `Client` gRPC send and `Service` gRPC receive / SQL `SEND`.
- Bound `DialogPool` memory to `O(ActiveEndpoints * DialogPoolSize)` and `PoisonMessageGuard` LRU to `10,000` entries.

---

## 7. Performance Testing Methodology

All performance targets (`NFR-002`, `NFR-004`–`NFR-008`, `NFR-018`) are validated reproducibly via **`[TestCategory("Performance")]`** tests inside `src/ServiceBroker.Net.Tests` (Phase 12):

### 7.1 Micro-Benchmarks (No SQL Server / No Network)
- Canonical JSON `MessageEnvelope` serialization & deserialization + Protobuf framing (`256 B`, `1 KB`, `16 KB`, `100 KB` payloads) — verifying `< 0.5 ms` and `< 8 KB` alloc per hop (`NFR-006`).
- `MessageTypeRegistry` lookup & `PartitionKey` hashing (`XxHash32`).
- `Client` `ConsumePipeline` dispatch overhead (0, 2, 5 filters + `AsyncServiceScope`).

### 7.2 Macro-Benchmarks (Live SQL Server 2022 + `ServiceBroker.Net.Service` + `ServiceBroker.Net.Client`)
Every macro run records CPU cores, RAM, disk IOPS, SQL Server version & recovery model, network RTT, `DialogPoolSize`, `ConcurrencyLimit`, `ReceiveBatchSize`, and payload size:

| Benchmark Scenario | Metric Captured | Target Reference |
| :--- | :--- | :--- |
| **Idle Queue Latency (p50/p95/p99)** | Client-to-Client `sentAt` -> `ConsumeAsync` entry + internal Service↔SQL hop | `NFR-004` (E2E `p50 <= 20 ms`, `p99 <= 75 ms`; SQL hop `p50 <= 15 ms`, `p99 <= 50 ms`) |
| **Sustained Throughput (Batch=1, Conc=8)** | Committed msg/sec over 60s steady state | `NFR-005` (`>= 500 msg/s`) |
| **Sustained Throughput (Batch=10, Conc=8)** | Committed msg/sec over 60s steady state | `NFR-005` (`>= 2,000 msg/s`) |
| **Multicast Pub/Sub (1 -> 5 Subscribers)** | Publish latency & `sys.transmission_queue` bytes vs. 5 individual `SEND`s | Verify single payload storage efficiency |
| **Horizontal Scale-Out (1 vs 2 vs 4 Clients, 1–2 Services)** | Aggregate throughput with 10ms simulated consumer latency | `NFR-007` (`>= 2.5x` at 4 hosts) |
| **Idle Resource Utilization (60s empty queues)** | SQL Server CPU %, batch requests/sec, `0` RT/s with 0 clients | `NFR-008` (`< 0.5%` CPU, `<= 1.6` RT/s at 8 workers) |
| **Soak Test (100,000 messages, Dialog Recycling ON)** | `sys.conversation_endpoints` row count, `tempdb` size, Client & Service Gen2 heap | `NFR-002`, `NFR-018` (flat trend) |
