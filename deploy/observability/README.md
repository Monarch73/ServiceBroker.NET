# ServiceBroker.NET Observability Pack

Pre-built **OpenTelemetry Collector**, **Prometheus** alert rules, and **Grafana** dashboard assets grounded 100% in the 46 verified `servicebroker.*` OpenTelemetry instruments emitted on `Meter("ServiceBroker.Net", "2.0.0")`.

## Files

| File | Purpose |
| :--- | :--- |
| [grafana-dashboard-servicebroker.json](./grafana-dashboard-servicebroker.json) | Grafana dashboard (`schemaVersion: 39`, dark style, UID `servicebroker-net-overview`) covering KPIs, throughput/latency, reliability/DLQ/faults, resilience/security, and scheduling/outbox/inbox/sagas. |
| [prometheus-alerts-servicebroker.yml](./prometheus-alerts-servicebroker.yml) | Prometheus alert rule group `servicebroker.rules` with 10 production alert rules. |
| [otel-collector-config.example.yml](./otel-collector-config.example.yml) | Minimal OTLP gRPC (`:4317`) / HTTP (`:4318`) collector config exposing Prometheus metrics on `:8889/metrics`. |

## Opt-In OTLP Setup (`ServiceBroker.Net.Service`)

`ServiceBroker.Net.Service` enables OpenTelemetry tracing and metrics export **only** when `OTEL_EXPORTER_OTLP_ENDPOINT` is non-empty (zero overhead or behavior change when unset). It does not serve a built-in `/metrics` HTTP endpoint.

Set standard OpenTelemetry environment variables on `ServiceBroker.Net.Service` (and optionally on your client apps calling `AddSource("ServiceBroker.Net")` / `AddMeter("ServiceBroker.Net")`):

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
OTEL_EXPORTER_OTLP_PROTOCOL=grpc
OTEL_SERVICE_NAME=servicebroker-service
```

When using the Helm chart, configure the opt-in `otel` block in `deploy/helm/servicebroker/values.yaml`:

```yaml
otel:
  endpoint: "http://otel-collector.monitoring.svc.cluster.local:4317"
  protocol: "grpc"
  serviceName: "servicebroker-service"
```

## OTel Collector -> Prometheus Scraping

1. Run the OpenTelemetry Collector with [otel-collector-config.example.yml](./otel-collector-config.example.yml) (Docker Compose or Kubernetes Deployment/sidecar).
2. Point Prometheus at port `8889`, path `/metrics`:

```yaml
scrape_configs:
  - job_name: servicebroker-otel-collector
    scrape_interval: 30s
    static_configs:
      - targets: ["otel-collector:8889"]
```

3. Load [prometheus-alerts-servicebroker.yml](./prometheus-alerts-servicebroker.yml) via `rule_files:` in `prometheus.yml` (or wrap it in a Prometheus Operator `PrometheusRule` CRD).
4. If you deploy the OTel Collector as a Kubernetes sidecar alongside `ServiceBroker.Net.Service`, expose container port `metrics` (`8889`) and set `serviceMonitor.enabled: true` in the Helm chart.

## Importing the Grafana Dashboard

1. Open **Grafana -> Dashboards -> New -> Import**.
2. Upload [grafana-dashboard-servicebroker.json](./grafana-dashboard-servicebroker.json).
3. Select your Prometheus datasource for the `DS_PROMETHEUS` input variable.
4. Use the `endpoint` dropdown (`$endpoint`) to filter endpoint-scoped panels by `messaging_destination_name`.

## OTel-to-Prometheus Mapping Notes

Every metric name in the dashboard and alert rules follows the OpenTelemetry-to-Prometheus specification:

- Dots (`.`) in instrument and attribute names become underscores (`_`).
- Annotation units such as `{message}`, `{event}`, `{stream}`, `{worker}`, `{saga}`, `{endpoint}` are stripped.
- Duration histograms with unit `ms` become `*_milliseconds_bucket`, `*_milliseconds_sum`, and `*_milliseconds_count`.
- Monotonic **`Counter`** instruments receive the `_total` suffix (e.g., `servicebroker.messages.consumed` -> `servicebroker_messages_consumed_total`).
- **`UpDownCounter`** instruments do **NOT** receive the `_total` suffix:
  - `servicebroker_grpc_streams_active`
  - `servicebroker_sql_workers_active`
  - `servicebroker_temporary_endpoints_active`
- There is **no** live queue-depth gauge exported over OpenTelemetry metrics (querying SQL Server queue counts on every scrape tick would add unnecessary database load).

## Complementing Counter Alerts with Live Queue & DLQ Depth

Counter-based alerts (`ServiceBrokerDeadLetterGrowth`, `ServiceBrokerPoisonMessageQuarantined`, `ServiceBrokerQueueDisabled`) detect *new* error events immediately. To inspect **current live** queue depth, dead-letter queue depth, disabled queue status, and `sys.transmission_queue` errors during incident triage, query the Management API:

```bash
curl -sS http://127.0.0.1:5000/api/v1/diagnostics/overview | jq .
```

The endpoint returns live SQL-backed counts per endpoint alongside recent transmission queue errors, keeping metric collection completely decoupled from SQL polling overhead.

## Validation

```bash
promtool check rules deploy/observability/prometheus-alerts-servicebroker.yml
```
