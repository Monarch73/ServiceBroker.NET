#!/usr/bin/env bash
set -euo pipefail

MESSAGE_COUNT=5000
WARMUP_COUNT=500
PAYLOAD_BYTES=1024
CONCURRENCY=8
SKIP_MULTI_REPLICA=false
OUTPUT_JSON=""
KEEP_STACK=false
STACK_STARTED=false

usage() {
  cat <<'EOF'
Usage: ./benchmarks/run-benchmarks.sh [options]

Options:
  --messages <n>         Measured messages per scenario (default: 5000)
  --warmup <n>           Warmup messages per scenario (default: 500)
  --payload-bytes <n>    ASCII payload size in bytes (default: 1024)
  --concurrency <n>      Producer and consumer concurrency (default: 8)
  --skip-multi-replica   Skip the 2-replica broker scenario
  --output-json <path>   Output path for the JSON report
  --keep-stack           Leave Docker Compose stack running after completion
  -h, --help             Show this help message
EOF
}

require_int() {
  local name="$1"
  local value="$2"
  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    echo "Error: $name must be a non-negative integer, got '$value'." >&2
    exit 1
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --messages)
      MESSAGE_COUNT="${2:-}"
      require_int "--messages" "$MESSAGE_COUNT"
      shift 2
      ;;
    --warmup)
      WARMUP_COUNT="${2:-}"
      require_int "--warmup" "$WARMUP_COUNT"
      shift 2
      ;;
    --payload-bytes)
      PAYLOAD_BYTES="${2:-}"
      require_int "--payload-bytes" "$PAYLOAD_BYTES"
      shift 2
      ;;
    --concurrency)
      CONCURRENCY="${2:-}"
      require_int "--concurrency" "$CONCURRENCY"
      shift 2
      ;;
    --skip-multi-replica)
      SKIP_MULTI_REPLICA=true
      shift
      ;;
    --output-json)
      OUTPUT_JSON="${2:-}"
      shift 2
      ;;
    --keep-stack)
      KEEP_STACK=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Error: unknown argument '$1'." >&2
      usage >&2
      exit 1
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.benchmark.yml"
PROJECT_NAME="servicebroker-bench"

SERVICE_HTTP_PORT="${BENCH_SERVICE_HTTP_PORT:-15000}"
SERVICE2_HTTP_PORT="${BENCH_SERVICE2_HTTP_PORT:-15002}"
TESTBENCH_HTTP_PORT="${BENCH_TESTBENCH_HTTP_PORT:-15100}"

if [[ ! -f "$COMPOSE_FILE" ]]; then
  echo "Error: Compose file not found: $COMPOSE_FILE" >&2
  exit 1
fi

if [[ -z "${MSSQL_SA_PASSWORD:-}" ]]; then
  if command -v openssl >/dev/null 2>&1; then
    RAND_HEX="$(openssl rand -hex 12)"
  else
    RAND_HEX="$(od -An -tx1 -N12 /dev/urandom | tr -d ' \n')"
  fi
  MSSQL_SA_PASSWORD="Bench!Pass${RAND_HEX}Aa1"
  export MSSQL_SA_PASSWORD
fi

if [[ -z "$OUTPUT_JSON" ]]; then
  TIMESTAMP="$(date -u +%Y%m%d-%H%M%S)"
  OUTPUT_JSON="${TMPDIR:-/tmp}/servicebroker-bench-${TIMESTAMP}.json"
fi

if docker compose version >/dev/null 2>&1; then
  COMPOSE_BASE=(docker compose -p "$PROJECT_NAME" -f "$COMPOSE_FILE")
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE_BASE=(docker-compose -p "$PROJECT_NAME" -f "$COMPOSE_FILE")
else
  echo "Error: Neither 'docker compose' nor 'docker-compose' is available on PATH." >&2
  exit 1
fi

cleanup() {
  local exit_code=$?
  if [[ "$STACK_STARTED" == true ]]; then
    if [[ "$KEEP_STACK" == false ]]; then
      echo "Tearing down benchmark stack '${PROJECT_NAME}'..."
      "${COMPOSE_BASE[@]}" --profile multi-replica down -v --remove-orphans >/dev/null 2>&1 || true
    else
      echo "Keeping benchmark stack '${PROJECT_NAME}' running (--keep-stack specified)."
    fi
  fi
  exit "$exit_code"
}
trap cleanup EXIT

json_escape() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  s="${s//$'\n'/\\n}"
  s="${s//$'\r'/\\r}"
  s="${s//$'\t'/\\t}"
  printf '%s' "$s"
}

wait_http_ok() {
  local url="$1"
  local timeout_sec="${2:-120}"
  local start_ts
  start_ts="$(date +%s)"

  while true; do
    if curl -fsS -o /dev/null --max-time 5 "$url" >/dev/null 2>&1; then
      return 0
    fi
    if (( $(date +%s) - start_ts >= timeout_sec )); then
      echo "Error: timed out waiting for ${url} to return HTTP 200 after ${timeout_sec}s." >&2
      return 1
    fi
    sleep 2
  done
}

collect_stats_json() {
  local services=("$@")
  local first=true
  local stats_json="["

  for svc in "${services[@]}"; do
    local cid
    cid="$("${COMPOSE_BASE[@]}" ps -q "$svc" 2>/dev/null | head -n 1 || true)"
    if [[ -z "$cid" ]]; then
      continue
    fi

    local line
    line="$(docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}' "$cid" 2>/dev/null | head -n 1 || true)"
    if [[ -z "$line" ]]; then
      continue
    fi

    IFS='|' read -r cname mem_usage cpu_pct <<< "$line"
    if [[ "$first" == false ]]; then
      stats_json+=","
    fi
    first=false
    stats_json+="{\"service\":\"$(json_escape "$svc")\",\"container\":\"$(json_escape "$cname")\",\"memUsage\":\"$(json_escape "$mem_usage")\",\"cpuPercent\":\"$(json_escape "$cpu_pct")\"}"
  done

  stats_json+="]"
  printf '%s' "$stats_json"
}

collect_stats_summary() {
  local services=("$@")
  local mem_parts=()
  local cpu_parts=()

  for svc in "${services[@]}"; do
    local cid
    cid="$("${COMPOSE_BASE[@]}" ps -q "$svc" 2>/dev/null | head -n 1 || true)"
    if [[ -z "$cid" ]]; then
      continue
    fi

    local line
    line="$(docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}' "$cid" 2>/dev/null | head -n 1 || true)"
    if [[ -z "$line" ]]; then
      continue
    fi

    IFS='|' read -r _cname mem_usage cpu_pct <<< "$line"
    mem_parts+=("${svc}: ${mem_usage}")
    cpu_parts+=("${svc}: ${cpu_pct}")
  done

  local mem_joined="n/a"
  local cpu_joined="n/a"
  if (( ${#mem_parts[@]} > 0 )); then
    mem_joined="${mem_parts[0]}"
    cpu_joined="${cpu_parts[0]}"
    local idx
    for (( idx = 1; idx < ${#mem_parts[@]}; idx++ )); do
      mem_joined+="; ${mem_parts[$idx]}"
      cpu_joined+="; ${cpu_parts[$idx]}"
    done
  fi
  printf '%s|%s' "$mem_joined" "$cpu_joined"
}

extract_metric() {
  local json="$1"
  local jq_expr="$2"
  local fallback_key="$3"

  if command -v jq >/dev/null 2>&1; then
    printf '%s' "$json" | jq -r "$jq_expr"
  else
    printf '%s' "$json" | sed -nE "s/.*\"${fallback_key}\":[[:space:]]*([0-9.]+).*/\1/p" | head -n 1
  fi
}

echo "Starting isolated benchmark stack '${PROJECT_NAME}' from ${REPO_ROOT} ..."
STACK_STARTED=true
if [[ "$SKIP_MULTI_REPLICA" == true ]]; then
  "${COMPOSE_BASE[@]}" up --build -d
else
  "${COMPOSE_BASE[@]}" --profile multi-replica up --build -d
fi

echo "Waiting for service readiness and TestBench liveness..."
wait_http_ok "http://localhost:${SERVICE_HTTP_PORT}/health/ready" 120
if [[ "$SKIP_MULTI_REPLICA" == false ]]; then
  wait_http_ok "http://localhost:${SERVICE2_HTTP_PORT}/health/ready" 120
fi
wait_http_ok "http://localhost:${TESTBENCH_HTTP_PORT}/health/live" 120

STARTED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
BENCH_URL="http://localhost:${TESTBENCH_HTTP_PORT}/api/testbench/benchmark/run"

SCENARIO_NAMES=(
  "Single-Node Send (Batch=1, Conc=${CONCURRENCY}, ${PAYLOAD_BYTES}B)"
  "Single-Node Batched Send (Batch=10, Conc=${CONCURRENCY}, ${PAYLOAD_BYTES}B)"
  "Single-Node Partitioned Send (Batch=1, Conc=${CONCURRENCY}, 16 Keys, ${PAYLOAD_BYTES}B)"
)
SCENARIO_PAYLOADS=(
  "{\"endpointName\":\"bench-send-b1\",\"messageCount\":${MESSAGE_COUNT},\"warmupCount\":${WARMUP_COUNT},\"payloadBytes\":${PAYLOAD_BYTES},\"producerConcurrency\":${CONCURRENCY},\"consumerConcurrency\":${CONCURRENCY},\"sendBatchSize\":1,\"receiveBatchSize\":1,\"mode\":\"send\",\"partitionKeyCount\":0,\"timeoutSeconds\":240}"
  "{\"endpointName\":\"bench-send-b10\",\"messageCount\":${MESSAGE_COUNT},\"warmupCount\":${WARMUP_COUNT},\"payloadBytes\":${PAYLOAD_BYTES},\"producerConcurrency\":${CONCURRENCY},\"consumerConcurrency\":${CONCURRENCY},\"sendBatchSize\":10,\"receiveBatchSize\":10,\"mode\":\"send\",\"partitionKeyCount\":0,\"timeoutSeconds\":240}"
  "{\"endpointName\":\"bench-send-part16\",\"messageCount\":${MESSAGE_COUNT},\"warmupCount\":${WARMUP_COUNT},\"payloadBytes\":${PAYLOAD_BYTES},\"producerConcurrency\":${CONCURRENCY},\"consumerConcurrency\":${CONCURRENCY},\"sendBatchSize\":1,\"receiveBatchSize\":1,\"mode\":\"send\",\"partitionKeyCount\":16,\"timeoutSeconds\":240}"
)
SCENARIO_SERVICES=(
  "servicebroker-service"
  "servicebroker-service"
  "servicebroker-service"
)

if [[ "$SKIP_MULTI_REPLICA" == false ]]; then
  SCENARIO_NAMES+=("Multi-Replica (2x Service) Send (Batch=1, Conc=${CONCURRENCY}, ${PAYLOAD_BYTES}B)")
  SCENARIO_PAYLOADS+=("{\"endpointName\":\"bench-send-2x\",\"messageCount\":${MESSAGE_COUNT},\"warmupCount\":${WARMUP_COUNT},\"payloadBytes\":${PAYLOAD_BYTES},\"producerConcurrency\":${CONCURRENCY},\"consumerConcurrency\":${CONCURRENCY},\"sendBatchSize\":1,\"receiveBatchSize\":1,\"mode\":\"send\",\"partitionKeyCount\":0,\"timeoutSeconds\":240,\"serviceGrpcUrls\":[\"http://servicebroker-service:5001\",\"http://servicebroker-service-2:5001\"]}")
  SCENARIO_SERVICES+=("servicebroker-service servicebroker-service-2")
fi

RESULTS_JSON="["
SUMMARY_ROWS=()

for i in "${!SCENARIO_NAMES[@]}"; do
  sname="${SCENARIO_NAMES[$i]}"
  payload="${SCENARIO_PAYLOADS[$i]}"
  read -r -a svc_list <<< "${SCENARIO_SERVICES[$i]}"

  echo "Running scenario: ${sname}"
  response_json="$(curl -fsS --max-time 300 -X POST "$BENCH_URL" -H 'Content-Type: application/json' -d "$payload")"
  stats_json="$(collect_stats_json "${svc_list[@]}")"
  stats_summary="$(collect_stats_summary "${svc_list[@]}")"
  IFS='|' read -r mem_summary cpu_summary <<< "$stats_summary"

  if (( i > 0 )); then
    RESULTS_JSON+=","
  fi
  RESULTS_JSON+="{\"scenario\":\"$(json_escape "$sname")\",\"metrics\":${response_json},\"containerStats\":${stats_json}}"

  tps="$(extract_metric "$response_json" '.messagesPerSecond' 'messagesPerSecond')"
  p50="$(extract_metric "$response_json" '.latency.p50Ms' 'p50Ms')"
  p95="$(extract_metric "$response_json" '.latency.p95Ms' 'p95Ms')"
  p99="$(extract_metric "$response_json" '.latency.p99Ms' 'p99Ms')"
  max_ms="$(extract_metric "$response_json" '.latency.maxMs' 'maxMs')"

  SUMMARY_ROWS+=("| ${sname} | ${tps} | ${p50} | ${p95} | ${p99} | ${max_ms} | ${mem_summary} | ${cpu_summary} |")
done
RESULTS_JSON+="]"

OS_DESC="$(uname -srm)"
CPU_NAME="Unknown"
LOGICAL_CORES="0"
TOTAL_RAM_GB="null"

if [[ -r /proc/cpuinfo ]]; then
  CPU_NAME="$(grep -m1 '^model name' /proc/cpuinfo | cut -d':' -f2- | sed 's/^[[:space:]]*//' || echo "Unknown")"
elif command -v sysctl >/dev/null 2>&1; then
  CPU_NAME="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo "Unknown")"
fi

if command -v nproc >/dev/null 2>&1; then
  LOGICAL_CORES="$(nproc)"
elif command -v sysctl >/dev/null 2>&1; then
  LOGICAL_CORES="$(sysctl -n hw.ncpu 2>/dev/null || echo "0")"
fi

if [[ -r /proc/meminfo ]]; then
  mem_kb="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)"
  if [[ -n "$mem_kb" ]]; then
    TOTAL_RAM_GB="$(awk -v kb="$mem_kb" 'BEGIN { printf "%.2f", kb / 1048576.0 }')"
  fi
elif command -v sysctl >/dev/null 2>&1; then
  mem_bytes="$(sysctl -n hw.memsize 2>/dev/null || true)"
  if [[ -n "$mem_bytes" ]]; then
    TOTAL_RAM_GB="$(awk -v b="$mem_bytes" 'BEGIN { printf "%.2f", b / 1073741824.0 }')"
  fi
fi

DOCKER_VERSION="$(docker version --format '{{.Server.Version}}' 2>/dev/null | head -n 1 || echo "Unknown")"
DOTNET_VERSION="$(dotnet --version 2>/dev/null | head -n 1 || echo "Unknown")"
SQL_VERSION="$("${COMPOSE_BASE[@]}" exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -h -1 -W -Q "SET NOCOUNT ON; SELECT @@VERSION;" 2>/dev/null | tr '\r\n' ' ' | sed -E 's/[[:space:]]+/ /g; s/^ //; s/ $//' || echo "Unknown")"
COMPLETED_AT_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

mkdir -p "$(dirname "$OUTPUT_JSON")"

RAW_REPORT="{\"startedAtUtc\":\"$(json_escape "$STARTED_AT_UTC")\",\"completedAtUtc\":\"$(json_escape "$COMPLETED_AT_UTC")\",\"parameters\":{\"messageCount\":${MESSAGE_COUNT},\"warmupCount\":${WARMUP_COUNT},\"payloadBytes\":${PAYLOAD_BYTES},\"concurrency\":${CONCURRENCY},\"skipMultiReplica\":${SKIP_MULTI_REPLICA}},\"host\":{\"os\":\"$(json_escape "$OS_DESC")\",\"cpu\":\"$(json_escape "$CPU_NAME")\",\"logicalCores\":${LOGICAL_CORES},\"totalRamGb\":${TOTAL_RAM_GB},\"dockerServerVersion\":\"$(json_escape "$DOCKER_VERSION")\",\"dotnetVersion\":\"$(json_escape "$DOTNET_VERSION")\",\"sqlServerVersion\":\"$(json_escape "$SQL_VERSION")\"},\"results\":${RESULTS_JSON}}"

if command -v jq >/dev/null 2>&1; then
  printf '%s' "$RAW_REPORT" | jq '.' > "$OUTPUT_JSON"
else
  printf '%s\n' "$RAW_REPORT" > "$OUTPUT_JSON"
fi

echo ""
echo "## Benchmark Summary"
echo ""
echo "| Scenario | Throughput (msg/s) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Service Mem | Service CPU |"
echo "| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |"
for row in "${SUMMARY_ROWS[@]}"; do
  echo "$row"
done

echo ""
echo "## Environment"
echo "- OS: ${OS_DESC}"
echo "- CPU: ${CPU_NAME} (${LOGICAL_CORES} logical cores)"
echo "- RAM: ${TOTAL_RAM_GB} GB"
echo "- Docker Server: ${DOCKER_VERSION}"
echo "- .NET SDK: ${DOTNET_VERSION}"
echo "- SQL Server: ${SQL_VERSION}"
echo "- JSON Report: ${OUTPUT_JSON}"
