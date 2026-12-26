# Wave 3 — Reproducible 1-Command Benchmarks (`TestBench` + `benchmarks/` + `docs/benchmarks.md`)

## Goal
Build a deterministic, 1-command benchmark runner powered by `ServiceBroker.Net.TestBench` capturing sustained throughput (`msg/s`), E2E latency (`p50`/`p95`/`p99`/`max`), and steady-state `ServiceBroker.Net.Service` memory footprint across single-node (`Batch=1` & `Batch=10`) and 2-replica broker deployments, then execute a real run and record dated, reproducible results in `docs/benchmarks.md`.

## Files to Create / Modify
1. **Additive Benchmark Support in `src/ServiceBroker.Net.TestBench/` (strictly 1 top-level type per file, file-scoped namespaces, XML docs):**
   - `Models/BenchmarkMessage.cs` — `[MessageType("urn:message:testbench:benchmark:v1")] public sealed record BenchmarkMessage(int Sequence, long SentTimestampTicks, string Payload);`
   - `Models/BenchmarkRunRequest.cs` — `EndpointName` (default `"bench-orders"`), `MessageCount` (`5000`, `100..100_000`), `WarmupCount` (`500`, `0..10_000`), `PayloadBytes` (`1024`, `64..65_536`), `ProducerConcurrency` (`8`, `1..32`), `ConsumerConcurrency` (`8`, `1..32`), `SendBatchSize` (`1`, `1..100`), `ReceiveBatchSize` (`1`, `1..100`), `Mode` (`"send"` | `"publish"`), `PartitionKeyCount` (`0`, `0..10_000`), `TimeoutSeconds` (`180`, `10..600`).
   - `Models/BenchmarkLatencyStats.cs` — `P50Ms`, `P95Ms`, `P99Ms`, `MeanMs`, `MaxMs`, `MinMs`.
   - `Models/BenchmarkRunResponse.cs` — `EndpointName`, `Mode`, `MessageCount`, `WarmupCount`, `PayloadBytes`, `ProducerConcurrency`, `ConsumerConcurrency`, `SendBatchSize`, `ReceiveBatchSize`, `PartitionKeyCount`, `ElapsedSeconds`, `MessagesPerSecond`, `Latency`, `TestBenchWorkingSetMb`, `CompletedAtUtc`.
   - `Services/BenchmarkPercentileCalculator.cs` — pure deterministic percentile helper (`Calculate(ReadOnlySpan<double> latenciesMs)`), cleanly unit-testable.
   - `Services/TestBenchBenchmarkRunner.cs` — creates isolated ephemeral `ServiceBroker.Net.Client` producer + consumer hosts pointed at `TestBenchOptions.ServiceGrpcUrl`, runs warmup, runs timed benchmark recording exact E2E `Stopwatch.GetElapsedTime` latencies into a pre-allocated `double[]` array, computes `BenchmarkLatencyStats` + `MessagesPerSecond`, and disposes hosts cleanly in `finally`.
   - Register `TestBenchBenchmarkRunner` as `Singleton` in `src/ServiceBroker.Net.TestBench/Program.cs` and map `POST /api/testbench/benchmark/run` in `src/ServiceBroker.Net.TestBench/Api/` (matching existing `TestBench` endpoint conventions).
2. **Unit Tests in `src/ServiceBroker.Net.Tests/Unit/TestBenchBenchmarkUnitTests.cs` (`[TestCategory("Unit")]`):**
   - Verify `BenchmarkPercentileCalculator` (`p50`/`p95`/`p99`/`min`/`max`/`mean` accuracy, single-element, unsorted input, empty rejection).
   - Verify `BenchmarkRunRequest` validation bounds (out-of-range counts/payloads/concurrency/modes throw `ServiceBrokerConfigurationException`).
   - Verify `ArchitectureGuardTests` still confirms `TestBench` never leaks into `Service`, `Client`, `Abstractions`, `Sagas`, `Outbox.Abstractions`, `EntityFrameworkCore`, or `Testing`.
3. **1-Command Benchmark Scripts & Compose Stack (`benchmarks/`):**
   - `benchmarks/docker-compose.benchmark.yml` — SQL Server 2022 + `mssql-init` (`sb_test_bench` with `ENABLE_BROKER`) + `servicebroker-service` (`ServiceBroker__DialogPoolSize=32`, `ServiceBroker__MaxTotalSqlReceiveWorkers=64`) + optional `--profile multi-replica` second broker replica (`servicebroker-service-2` + lightweight TCP/HTTP2 round-robin or dual-endpoint test) + `servicebroker-testbench`.
   - `benchmarks/run-benchmarks.ps1` (Windows / cross-platform PowerShell 7) and `benchmarks/run-benchmarks.sh` (Linux/macOS Bash):
     - Single command (`./benchmarks/run-benchmarks.ps1` / `./benchmarks/run-benchmarks.sh`) starts stack, waits for `/health/ready` & TestBench `/health/live`, runs:
       1. `Single-Node Send (Batch=1, Conc=8, 1 KB)`
       2. `Single-Node Batched Send (Batch=10, Conc=8, 1 KB)`
       3. `Single-Node Partitioned Send (Batch=1, Conc=8, 16 Keys, 1 KB)`
       4. `Multi-Replica (2x Service) Send (Batch=1, Conc=8, 1 KB)` (when `-IncludeMultiReplica` / `--multi-replica` or default full suite)
     - Captures steady-state `ServiceBroker.Net.Service` memory (`docker stats --no-stream`), host CPU/RAM/OS/Docker/SQL Server version, writes timestamped JSON + prints Markdown table, and tears down containers (`docker compose down -v`) in `finally`/`trap`.
   - `benchmarks/README.md` — Usage flags & reproduction guide.
4. **Execute Live Benchmark Run & Author `docs/benchmarks.md`:**
   - Run `./benchmarks/run-benchmarks.ps1` on the local machine.
   - Record the real, dated results, hardware specs, SQL Server version, payload size, concurrency, and full reproduction command in `docs/benchmarks.md` (zero fabricated figures, zero competitor comparisons).

## Verification Gate
1. `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`
2. `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`)
3. `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --blame-hang-timeout 30s --filter TestCategory=Unit` (all 908+ tests pass, including new `TestBenchBenchmarkUnitTests` and `ArchitectureGuardTests`)
4. Confirm `./benchmarks/run-benchmarks.ps1` ran cleanly end-to-end, produced real dated metrics in `docs/benchmarks.md`, and left zero orphan Docker containers running.
