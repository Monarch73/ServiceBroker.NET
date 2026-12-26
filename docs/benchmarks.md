# Benchmarks

Reproducible, durable end-to-end messaging benchmarks for **ServiceBroker.NET** executed against real containerized **SQL Server 2022** using the 1-command harness under [`benchmarks/`](../benchmarks/README.md) and the non-production `POST /api/testbench/benchmark/run` endpoint in `ServiceBroker.Net.TestBench`.

> All figures below are **durable SQL Server Service Broker commits** (every send/batch commits inside a SQL transaction and every consumer acknowledgement commits inside a SQL `RECEIVE` transaction). No in-memory shortcuts and no external broker comparisons are included.

## Run Date & Reproduction

- **Run Window (UTC):** `2026-12-26T18:42:43Z` – `2026-12-26T18:46:03Z`
- **Parameters:** `5,000` measured messages · `500` warmup messages · `1,024` byte UTF-8 payload · `8` concurrent producers & `8` concurrent consumers (`Send` mode)
- **Reproduce (Windows / PowerShell 7):**

  ```powershell
  pwsh -File benchmarks/run-benchmarks.ps1
  ```

- **Reproduce (Linux / macOS / Bash):**

  ```bash
  ./benchmarks/run-benchmarks.sh
  ```

## Test Environment

| Component | Specification |
| :--- | :--- |
| **Host OS** | Microsoft Windows 10.0.26300 |
| **CPU** | Intel(R) Core(TM) i7-8850H CPU @ 2.60GHz (12 logical cores) |
| **Host RAM** | 15.79 GB (Docker VM memory limit: 7.653 GiB) |
| **Docker Server** | `29.10.0` (classic builder) |
| **.NET SDK** | `10.0.405` (`net10.0`, `Release` container images) |
| **SQL Server** | SQL Server 2022 (RTM-CU28, KB5125472) `16.0.4325.4` Developer Edition (64-bit) on Ubuntu 22.04.5 LTS |
| **Broker Settings** | `ProvisioningMode=AutoCreate`, `DialogPoolSize=32`, `MaxTotalSqlReceiveWorkers=64` |

## Results (`2026-12-26`)

| Scenario | Replicas | Throughput (msg/s) | Elapsed (s) | Min (ms) | p50 (ms) | Mean (ms) | p95 (ms) | p99 (ms) | Max (ms) | Service Memory | TestBench Working Set |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | ---: |
| **Single-Node Send** (`Batch=1`, `Conc=8`, `1024B`) | 1 | `354.85` | `14.091` | `17.96` | `302.77` | `366.25` | `765.23` | `808.98` | `825.71` | `84.64 MiB` | `131.91 MiB` |
| **Single-Node Batched Send** (`Batch=10`, `Conc=8`, `1024B`) | 1 | `378.24` | `13.219` | `41.78` | `5,975.47` | `5,917.15` | `10,127.52` | `10,389.02` | `10,457.71` | `79.74 MiB` | `130.20 MiB` |
| **Single-Node Partitioned Send** (`Batch=1`, `Conc=8`, `16 Keys`, `1024B`) | 1 | `527.94` | `9.471` | `14.43` | `165.32` | `158.40` | `270.77` | `314.68` | `328.94` | `81.36 MiB` | `132.30 MiB` |
| **Multi-Replica Send** (`Batch=1`, `Conc=8`, `1024B`) | 2 | `444.79` | `11.241` | `8.46` | `94.59` | `91.78` | `159.97` | `172.02` | `212.65` | `78.42 MiB` + `82.66 MiB` | `138.47 MiB` |

> **Container CPU note:** `docker stats --no-stream` snapshots were captured immediately after each scenario completed. Because the scenario had just drained its final batch, idle post-run CPU percentages (`0.01%`–`0.24%`) reflect quiesced state rather than peak mid-burst CPU. In the first scenario (`92.47%`), the snapshot caught the tail end of GC/settlement work. Steady-state memory footprint stayed consistently around **`78–85 MiB` per `ServiceBroker.Net.Service` replica** across all runs.

### Key Observations (This Laptop Run)

- **Partitioning (`16` keys):** Highest single-node throughput (**`527.94 msg/s`**, **+49%** over unpartitioned `Batch=1`) and roughly **2× lower p50 latency** (`165.32 ms` vs `302.77 ms`), because distinct conversation groups let SQL Server dispatch parallel `WAITFOR (RECEIVE)` workers without contending on the same dialog handle.
- **Horizontal Multi-Replica (`2× Service`):** Lowest tail latency of all runs (**`94.59 ms` p50**, **`172.02 ms` p99** — **3.2×** and **4.7×** lower than single-node `Batch=1`) and **+25%** throughput (`444.79 msg/s`), confirming multiple broker replicas share the same SQL Server database cleanly with zero extra clustering middleware.
- **Batched Send (`Batch=10`, `ReceiveBatchSize=10`):** Slightly higher aggregate throughput (`378.24 msg/s`) and lower broker memory (`79.74 MiB`), with elevated queue-wait latency (`5.98 s` p50) because producers push 10-message SQL transactions ahead of consumer drain on a single laptop SQL Server instance. Use larger batches for throughput-oriented ingestion pipelines and `Batch=1` + partitioning/replicas for latency-sensitive workflows.
- **Concurrent Batch Deadlock Hardening:** Executing this benchmark uncovered a real SQL Server Error `1205` deadlock under 8-way concurrent `SendBatchAsync` calls. Fixing it in `BrokerEngine` (reusing a single round-robin dialog slot per target per unordered batch, sorting locks canonically by `(TargetServiceUri, SlotIndex)`, and adding bounded Error `1205` retry) eliminated deadlocks across all 4 scenarios.

## Methodology

1. **Isolated Stack:** Each run launches a dedicated Compose project (`servicebroker-bench`) containing SQL Server 2022, a one-shot initializer creating `sb_test_bench` with `ENABLE_BROKER`, one or two `ServiceBroker.Net.Service` containers, and `ServiceBroker.Net.TestBench`. All containers and volumes are destroyed on exit.
2. **Warmup Isolation:** Every scenario sends `500` warmup messages with negative `Sequence` values (`-1 .. -500`) and waits until all warmup deliveries are acknowledged before starting the timed phase (`0 .. 4,999`). Warmup samples never enter latency arrays.
3. **End-to-End Timing:** Each measured message records `Stopwatch.GetTimestamp()` immediately before the client invokes `SendAsync` / `SendBatchAsync` / `PublishAsync` / `PublishBatchAsync`, and the consumer records `Stopwatch.GetElapsedTime(sentTimestampTicks).TotalMilliseconds` upon delivery inside a pre-allocated `double[]` array. Both producer and consumer execute inside the same `TestBench` container, eliminating cross-host clock skew.
4. **Percentiles:** `BenchmarkPercentileCalculator` computes exact `min`, `max`, `mean`, and nearest-rank percentiles (`clamp(ceil(p * N) - 1, 0, N - 1)`) for `p50`, `p95`, and `p99`.
5. **Memory Capture:** Immediately after each scenario finishes, `docker stats --no-stream` records live container memory usage for every active `ServiceBroker.Net.Service` replica alongside `Environment.WorkingSet` from `ServiceBroker.Net.TestBench`.

## Tuning Levers

- **`ServiceBroker__DialogPoolSize` (default `16`, benchmarked at `32`):** Increases concurrent non-blocking SQL dialog handles per target service.
- **`ServiceBroker__MaxTotalSqlReceiveWorkers` (default `64`):** Caps concurrent `WAITFOR (RECEIVE)` loops per broker replica.
- **`PartitionKeyCount`:** Distributes work across distinct SQL conversation groups while preserving strict FIFO ordering per key.
- **`SendBatchSize` / `ReceiveBatchSize`:** Reduces per-message SQL commit overhead at the cost of higher per-message tail latency under bursty producers.
- **Horizontal Replicas (`2+ × ServiceBroker.Net.Service`):** Shares the same SQL Server database for stateless gRPC/worker scaling without additional consensus layers.
