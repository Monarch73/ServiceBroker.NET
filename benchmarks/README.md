# ServiceBroker.Net Benchmark Suite

One-command, reproducible benchmark runner backed by `ServiceBroker.Net.TestBench` and an isolated Docker Compose stack (`-p servicebroker-bench`).

## Prerequisites

- Docker Engine or Docker Desktop (with Compose v2)
- One of:
  - **Windows / cross-platform:** PowerShell 7 (`pwsh`)
  - **Linux / macOS:** Bash, `curl`, and optionally `jq` for pretty-printed JSON output and reliable field parsing
- Optional: .NET 10 SDK installed on the host (recorded in environment metadata when available)

The runner generates a strong ephemeral `MSSQL_SA_PASSWORD` automatically if the environment variable is not already set and never prints the password to stdout.

## Quickstart

### Windows / PowerShell 7

```powershell
./benchmarks/run-benchmarks.ps1
```

### Linux / macOS

```bash
chmod +x ./benchmarks/run-benchmarks.sh
./benchmarks/run-benchmarks.sh
```

Both commands build and start SQL Server 2022, provision `[sb_test_bench]` with `ENABLE_BROKER`, launch one or two `ServiceBroker.Net.Service` containers plus `ServiceBroker.Net.TestBench`, execute the scenario suite, record `docker stats --no-stream` memory and CPU usage alongside host/Docker/SQL Server metadata, write a timestamped JSON report, print a Markdown summary table, and tear down all containers and volumes on exit (`down -v --remove-orphans`).

## CLI Flags

| PowerShell (`run-benchmarks.ps1`) | Bash (`run-benchmarks.sh`) | Default | Description |
| --- | --- | --- | --- |
| `-MessageCount <int>` | `--messages <n>` | `5000` | Measured messages per scenario (`100..100000`) |
| `-WarmupCount <int>` | `--warmup <n>` | `500` | Unmeasured warmup messages before timing (`0..10000`) |
| `-PayloadBytes <int>` | `--payload-bytes <n>` | `1024` | ASCII payload size in bytes (`64..65536`) |
| `-Concurrency <int>` | `--concurrency <n>` | `8` | Producer and consumer concurrency (`1..32`) |
| `-SkipMultiReplica` | `--skip-multi-replica` | Off | Skip the 2-replica `servicebroker-service-2` profile and scenario |
| `-OutputJsonPath <path>` | `--output-json <path>` | Temp file | Destination path for the structured JSON report |
| `-KeepStack` | `--keep-stack` | Off | Leave containers running after completion for inspection |

Host port defaults can also be overridden via environment variables:

- `BENCH_SERVICE_HTTP_PORT` (default `15000`)
- `BENCH_SERVICE_GRPC_PORT` (default `15001`)
- `BENCH_SERVICE2_HTTP_PORT` (default `15002`)
- `BENCH_SERVICE2_GRPC_PORT` (default `15003`)
- `BENCH_TESTBENCH_HTTP_PORT` (default `15100`)

## Scenarios

| # | Scenario | Endpoint | Send / Receive Batch | Partition Keys | Replicas |
| --- | --- | --- | :---: | :---: | :---: |
| 1 | Single-Node Send | `bench-send-b1` | `1 / 1` | `0` | 1 |
| 2 | Single-Node Batched Send | `bench-send-b10` | `10 / 10` | `0` | 1 |
| 3 | Single-Node Partitioned Send | `bench-send-part16` | `1 / 1` | `16` | 1 |
| 4 | Multi-Replica (2x Service) Send | `bench-send-2x` | `1 / 1` | `0` | 2 |

Scenario 4 runs automatically unless `-SkipMultiReplica` / `--skip-multi-replica` is passed.

## Stack Configuration

The isolated stack (`benchmarks/docker-compose.benchmark.yml`) configures:

- `mssql`: `mcr.microsoft.com/mssql/server:2022-latest` with a `/opt/mssql-tools18/bin/sqlcmd` healthcheck
- `mssql-init`: one-shot container creating `[sb_test_bench]` and enabling Service Broker
- `servicebroker-service` (and `servicebroker-service-2` under `--profile multi-replica`):
  - `ServiceBroker__ProvisioningMode=AutoCreate`
  - `ServiceBroker__DialogPoolSize=32`
  - `ServiceBroker__MaxTotalSqlReceiveWorkers=64`
- `servicebroker-testbench`: drives `POST /api/testbench/benchmark/run` against the broker replica(s)

## Results & Methodology

For dated benchmark results, hardware specifications, and methodology notes, see [../docs/benchmarks.md](../docs/benchmarks.md).
