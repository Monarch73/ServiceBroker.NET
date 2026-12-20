# 13 — Long-Running Job Consumers (`ServiceBroker.Net.Jobs`)

| Field | Value |
| :--- | :--- |
| **Priority** | **#13** (`v2.3` Workflows & Advanced Routing) |
| **Estimated Adoption Multiplier** | **6.5 / 10** — Critical for workloads exceeding `MaxDeliveryLeaseDuration` (video transcoding, PDF generation, large ETL exports, ML inference) where holding a SQL `RECEIVE` transaction open for minutes/hours would pin the transaction log. |
| **Relative Effort** | `L` |
| **Target Projects / Packages** | New packable NuGet `src/ServiceBroker.Net.Jobs` (+ optional job state persistence adapter in `ServiceBroker.Net.EntityFrameworkCore`). |
| **Dependencies** | Recommended: [`03-message-scheduling.md`](./03-message-scheduling.md) (retry/timeout scheduling) and [`09-fault-events-and-lifecycle-observers.md`](./09-fault-events-and-lifecycle-observers.md) (fault events). |
| **Breaking-Change Risk** | Low (purely additive new package; zero changes to core SQL transaction guarantees). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

Because `ServiceBroker.Net.Service` holds an **open SQL Server `RECEIVE` transaction** while a client processes a delivery (`ADR-011`), normal `IConsumer<T>` handlers are bounded by `MaxDeliveryLeaseDuration` (default 5 minutes). Running a 30-minute video export inside `ConsumeAsync` would:
- Pin SQL Server's active transaction log (risking `tempdb`/log exhaustion),
- Tie up a precious SQL receive worker slot (`MaxTotalSqlReceiveWorkers`).

MassTransit's **Job Consumers** (`IJobConsumer<T>`) solve this by decoupling job acceptance from background execution with durable status tracking, heartbeats, cancellation, and concurrency limits.

---

## 2. Architecture & Design

**Accept-Fast, Execute-Detached** state machine running inside the worker app:

1. **Submit (`SubmitJob<TJob>`):** Producer sends/publishes a job command (or calls `IJobClient<TJob>.SubmitAsync(...)` returning `JobId`).
2. **Accept & ACK Immediately:** An internal short-lived consumer persists `JobRecord` (`Status = Submitted`, `JobId`, `JobType`, `Payload`, `Arguments`, `RetryAttempt`, `ConcurrencyKey`) in `IJobStateStore`, emits `JobSubmitted`, and **immediately `ACK`s** the SQL Service Broker `RECEIVE` transaction (`< 20 ms` lock time!).
3. **Bounded Background Execution (`JobExecutionHost`):**
   - Respects per-job-type `ConcurrentJobLimit` (global or local via `IJobStateStore` lease).
   - Marks `Status = Running`, publishes `JobStarted`, runs `IJobConsumer<TJob>.Run(JobContext<TJob>)` with a dedicated `CancellationToken` and periodic lease heartbeat updating `LastHeartbeatUtc`.
4. **Completion / Cancellation / Fault:**
   - Completion → marks `Status = Completed`, publishes `JobCompleted<TJob>`.
   - Cancellation (`CancelJob`) → signals the executing replica's `CancellationTokenSource` (via temporary fan-out control event from Feature `10` or heartbeat flag), marks `Status = Cancelled`.
   - Failure → schedules retry via `IMessageScheduler` (Feature `03`) or marks `Status = Faulted` and publishes `JobFaulted<TJob>` (Feature `09` style).
5. **Orphan Recovery:** A lightweight watchdog detects `Status = Running` jobs whose `LastHeartbeatUtc` expired (worker pod crashed) and re-submits them according to the retry policy.

---

## 3. Public API Design

Namespace: `ServiceBroker.Net.Jobs`
- `public interface IJobConsumer<in TJob> where TJob : class`
  - `Task RunAsync(JobContext<TJob> context)`
- `public interface JobContext<out TJob> where TJob : class`
  - `Guid JobId { get; }`, `TJob Job { get; }`, `int RetryAttempt { get; }`, `CancellationToken CancellationToken { get; }`
  - `Task SetJobProgressValueAsync(long value, long? limit = null, CancellationToken ct = default)`
- `public interface IJobStateStore` (with `InMemoryJobStateStore` built in + EF Core adapter in `ServiceBroker.Net.EntityFrameworkCore`).
- `AddJobConsumer<TConsumer, TJob>(Action<JobOptions<TJob>>? configure = null)`

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Core Contracts & Lifecycle Events (`ServiceBroker.Net.Jobs`):**
   - `IJobConsumer<T>`, `JobContext<T>`, `JobOptions<T>`, `JobRecord`, `JobStatus`, `IJobStateStore`, `SubmitJob<T>`, `CancelJob`, `JobStarted`, `JobCompleted`, `JobFaulted`, `JobProgressUpdated`.
2. **Wave 2 — Execution Host & Heartbeat / Recovery Loop:**
   - Implement `JobExecutionHost`, `InMemoryJobStateStore`, progress throttling, graceful shutdown cancellation, and stale-heartbeat orphan recovery.
3. **Wave 3 — EF Core Job State Store & `IJobClient<T>`:**
   - Add `EntityFrameworkJobStateStore<TDbContext>` in `ServiceBroker.Net.EntityFrameworkCore` for multi-replica coordination.
   - Add `IJobClient<TJob>` (`SubmitAsync`, `CancelAsync`, `GetJobStateAsync`).
4. **Wave 4 — Tests & Review:**
   - Unit + integration tests covering a simulated long job completing with zero open SQL `RECEIVE` transactions during execution, mid-job cancellation, crash-orphan recovery, and `ConcurrentJobLimit` enforcement.

---

## 5. Risks & Guardrails

- **No Broker-Side Job Tables:** Store job state in the worker application's own database (`IJobStateStore`), honoring `ADR-001` (Service Broker remains strictly a transport, not a generic app state database).
- **Progress Event Floods:** Throttle `SetJobProgressValueAsync` emissions (e.g., max 1 event / second) so progress updates don't swamp queues.
- **At-Least-Once Re-Execution:** Clearly document that `IJobConsumer<T>` implementations should be idempotent across crash recovery retries.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Accept-and-ACK immediately, `ConcurrentJobLimit` enforcement, progress throttling, cancellation token propagation, retry exhaustion publishes `JobFaulted`, orphan heartbeat takeover. |
| **Integration (SQL Server)** | Verify zero open `sys.dm_tran_active_transactions` / receive worker slots held during a 10-second job execution with a 1-second `DeliveryLeaseTimeout`. |
