# Wave 2 — Production Helm Chart, Observability Pack & `.NET Aspire` Sample

## Goal
Deliver production-ready Kubernetes, Prometheus/Grafana observability, and `.NET Aspire` developer evaluation artifacts under `deploy/` and `samples/`, 100% aligned with verified `ServiceBroker.Net.Service` runtime settings and verified `servicebroker.*` OpenTelemetry metrics.

## Deliverables

### Part A — Kubernetes Helm v3 Chart (`deploy/helm/servicebroker/`)
Create:
- `deploy/helm/servicebroker/Chart.yaml` (`apiVersion: v2`, `name: servicebroker`, `type: application`, `version: 1.0.0`, `appVersion: "6.0.4"`, `keywords: [sql-server, service-broker, messaging, grpc, dotnet]`, MIT source/home URLs, zero third-party trademarks).
- `deploy/helm/servicebroker/.helmignore`
- `deploy/helm/servicebroker/values.yaml` with clean, documented defaults matching real `ServiceBroker.Net.Service` config:
  - `image: { repository: ghcr.io/monarch73/servicebroker.net, pullPolicy: IfNotPresent, tag: "" }`
  - `replicaCount: 2`
  - `service: { grpcPort: 5001, grpcAppProtocol: kubernetes.io/h2c, httpPort: 5000, type: ClusterIP }`
  - `sql: { existingSecret: "servicebroker-sql", existingSecretKey: "connection-string", createSecret: false, connectionString: "" }`
  - `broker:` real verified keys (`provisioningMode: ValidateOnly`, `schemaName: sb`, `dialogPoolSize: 16`, `maxTotalSqlReceiveWorkers: 64`, `maxClientCreditsPerStream: 256`, `shutdownTimeout: "00:00:30"`, `allowTemporaryEndpointDdl: false`, `maxTemporaryEndpoints: 256`, `replyEndpointName: ""`)
  - `management:` (`enableWebUi: true`, `enableOpenApi: true`, `readOnlyMode: false`, `enablePayloadInspection: false`, `allowAdministrativeDialogCleanup: false`)
  - `security:` (`grpcMode: None`, `managementMode: Anonymous`)
  - `extraEnv: []`, `extraEnvFrom: []`, `extraVolumes: []`, `extraVolumeMounts: []`
  - `podSecurityContext`: `runAsNonRoot: true`, `runAsUser: 1654`, `runAsGroup: 1654`, `fsGroup: 1654`, `seccompProfile: { type: RuntimeDefault }`
  - `securityContext`: `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities: { drop: ["ALL"] }`
  - `probes`: `startupProbe` (`/health/live`), `livenessProbe` (`/health/live`), `readinessProbe` (`/health/ready`) on port `http` (`5000`)
  - `terminationGracePeriodSeconds: 45`
  - `resources`: sensible production requests/limits (`cpu: 250m/1000m`, `memory: 256Mi/512Mi`)
  - `pdb: { enabled: true, minAvailable: 1 }`
  - `hpa: { enabled: false, minReplicas: 2, maxReplicas: 8, targetCPUUtilizationPercentage: 75 }`
  - `networkPolicy: { enabled: true, grpcIngressFrom: [], managementIngressFrom: [], monitoringIngressFrom: [] }`
  - `serviceMonitor: { enabled: false, port: metrics, path: /metrics, interval: 30s, scrapeTimeout: 10s, additionalLabels: {} }` (commented clearly: requires OTel Collector sidecar or custom `/metrics` exporter; see `deploy/observability/README.md`)
- Templates under `deploy/helm/servicebroker/templates/`:
  - `_helpers.tpl`, `serviceaccount.yaml`, `secret.yaml` (conditional on `sql.createSecret`), `deployment.yaml` (includes `/tmp` `emptyDir` mount for `readOnlyRootFilesystem: true`), `service-grpc.yaml`, `service-management.yaml`, `pdb.yaml`, `hpa.yaml`, `networkpolicy.yaml`, `servicemonitor.yaml`, `NOTES.txt`.
- `deploy/helm/servicebroker/README.md` with install, upgrade, zero-DDL `ValidateOnly` + `NetworkPolicy` isolation, and mTLS certificate mounting examples.

### Part B — Observability Pack (`deploy/observability/`)
Every metric and label MUST match Section 4 of `docs/fullfeature/19/README.md` verbatim:
1. `deploy/observability/grafana-dashboard-servicebroker.json`:
   - Grafana schema `v39`, dark-friendly, datasource template variable `${DS_PROMETHEUS}`, endpoint filter variable `$endpoint` (`label_values(servicebroker_messages_consumed_total, messaging_destination_name)`).
   - **Row 1 — Overview KPIs:** Active gRPC Streams (`sum(servicebroker_grpc_streams_active)`), Active SQL Workers (`sum(servicebroker_sql_workers_active)`), Active Temporary Endpoints (`sum(servicebroker_temporary_endpoints_active)`), Disabled Queues (`sum(increase(servicebroker_queue_disabled_total[5m]))`), Poison Quarantined (`sum(increase(servicebroker_poison_quarantined_total[15m]))`), Authz Denials (`sum(increase(servicebroker_authz_denied_total[15m]))`).
   - **Row 2 — Throughput & Latency:** Send / Publish / Receive / Consumed rates (`rate(servicebroker_messages_{sent,published,received,consumed}_total[5m])`); Consumer Process Latency p50 / p95 / p99 (`histogram_quantile(0.50|0.95|0.99, sum by (le) (rate(servicebroker_message_process_duration_milliseconds_bucket[5m])))`); Batch Size & Batch Process Duration p95 (`servicebroker_batch_size_bucket`, `servicebroker_batch_process_duration_milliseconds_bucket`).
   - **Row 3 — Reliability, DLQ & Faults:** DLQ Growth by Endpoint & Reason (`sum by (messaging_destination_name, servicebroker_dlq_reason) (increase(servicebroker_messages_dead_lettered_total[5m]))`), Immediate vs Delayed Retries (`servicebroker_messages_retried_total` by `servicebroker_retry_tier`), Fault<T> Published (`servicebroker_faults_published_total`), Observer Errors (`servicebroker_observers_errors_total` by `servicebroker_observer_kind`), Lease Expirations (`servicebroker_leases_expired_total`), Dialog Errors (`servicebroker_dialog_errors_total`).
   - **Row 4 — Resilience & Security:** Kill Switch & Circuit Breaker Transitions (`servicebroker_kill_switch_transitions_total`, `servicebroker_circuit_breaker_transitions_total`, `servicebroker_circuit_breaker_rejected_total`), Rate Limit Wait p95 (`servicebroker_rate_limit_wait_duration_milliseconds_bucket`), Auth Attempts (`servicebroker_auth_attempts_total` by `servicebroker_auth_scheme`, `servicebroker_auth_outcome`) & Authz Denials (`servicebroker_authz_denied_total` by `servicebroker_acl_operation`).
   - **Row 5 — Scheduling, Outbox/Inbox & Sagas:** Scheduled vs Dispatched vs Cancelled (`servicebroker_messages_{scheduled,schedule_dispatched,schedule_cancelled}_total`), Outbox Enqueued/Delivered/Failures (`servicebroker_outbox_{enqueued,delivered,delivery_failures}_total`), Inbox Processed vs Duplicates Skipped (`servicebroker_inbox_{processed,duplicates_skipped}_total`), Saga Started/Finalized/Conflicts/Duration p95 (`servicebroker_sagas_{started,finalized,concurrency_conflicts}_total`, `servicebroker_sagas_duration_milliseconds_bucket`).
2. `deploy/observability/prometheus-alerts-servicebroker.yml`:
   - Alert rules group `servicebroker.rules` using 100% real verified metrics:
     - `ServiceBrokerQueueDisabled` (`critical`): `increase(servicebroker_queue_disabled_total[5m]) > 0`
     - `ServiceBrokerPoisonMessageQuarantined` (`warning`): `increase(servicebroker_poison_quarantined_total[15m]) > 0`
     - `ServiceBrokerDeadLetterGrowth` (`warning`): `sum by (messaging_destination_name) (increase(servicebroker_messages_dead_lettered_total[10m])) >= 5`
     - `ServiceBrokerHighAuthzDenials` (`warning`): `sum by (servicebroker_acl_operation) (increase(servicebroker_authz_denied_total[5m])) >= 10`
     - `ServiceBrokerConsumerLatencyHighP99` (`warning`): `histogram_quantile(0.99, sum by (le, messaging_destination_name) (rate(servicebroker_message_process_duration_milliseconds_bucket[5m]))) > 5000`
     - `ServiceBrokerFaultEventsSpike` (`warning`): `sum by (messaging_destination_name) (increase(servicebroker_faults_published_total[10m])) >= 5`
     - `ServiceBrokerObserverErrors` (`warning`): `sum by (servicebroker_observer_kind) (increase(servicebroker_observers_errors_total[10m])) > 0`
     - `ServiceBrokerLeaseExpirations` (`warning`): `sum by (messaging_destination_name) (increase(servicebroker_leases_expired_total[10m])) >= 3`
     - `ServiceBrokerKillSwitchTripped` (`warning`): `sum by (messaging_destination_name) (increase(servicebroker_kill_switch_transitions_total{servicebroker_resilience_state="open"}[5m])) > 0`
     - `ServiceBrokerOutboxDeliveryFailures` (`warning`): `sum(increase(servicebroker_outbox_delivery_failures_total[10m])) >= 5`
3. `deploy/observability/otel-collector-config.example.yml`: Minimal OTLP receiver -> Prometheus exporter (`:8889/metrics`) config ready for Docker Compose or Kubernetes sidecar.
4. `deploy/observability/README.md`: Import instructions, OTel-to-Prometheus metric mapping notes, and how live queue/DLQ depth complements counter alerts via `GET /api/v1/diagnostics/overview`.

### Part C — Standalone `.NET Aspire` Sample (`samples/ServiceBroker.Net.Aspire/`)
Isolated outside `ServiceBroker.Net.slnx`:
- `samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx`
- `samples/ServiceBroker.Net.Aspire/Directory.Build.props` (standalone, does NOT import root; sets `net10.0`, C# `14.0`, `Nullable=enable`, `ImplicitUsings=enable`, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`).
- `samples/ServiceBroker.Net.Aspire/ServiceDefaults/` — wires OpenTelemetry Tracing (`AddSource(ServiceBrokerDiagnostics.ActivitySourceName)`), Metrics (`AddMeter(ServiceBrokerMetrics.MeterName)`), OTLP exporter, and default health checks.
- `samples/ServiceBroker.Net.Aspire/Contracts/` — `OrderSubmitted` record (`[MessageType("urn:message:aspire-demo:order-submitted:v1")]`) referencing published `ServiceBroker.Net.Abstractions` `6.0.4`.
- `samples/ServiceBroker.Net.Aspire/AppHost/` — wires:
  - `AddSqlServer("sql")` + `AddDatabase("ServiceBroker")` with `.WithCreationScript(...)` enabling `ENABLE_BROKER`.
  - `AddContainer("servicebroker", "ghcr.io/monarch73/servicebroker.net", "6.0.4")` with HTTP `:5000` (`WithHttpHealthCheck("/health/ready")`), gRPC `:5001`, `ConnectionStrings__ServiceBroker`, `ServiceBroker__ProvisioningMode=AutoCreate`, `WaitFor(sqlDb)`.
  - `PublisherApi` & `OrderWorker` referencing the broker's gRPC endpoint and `WaitFor(broker)`.
- `samples/ServiceBroker.Net.Aspire/PublisherApi/` — Minimal API `POST /orders` publishing `OrderSubmitted` via `ServiceBroker.Net.Client` `6.0.4` (zero SQL credentials).
- `samples/ServiceBroker.Net.Aspire/OrderWorker/` — Background worker consuming `OrderSubmitted` via `IConsumer<OrderSubmitted>` and emitting structured logs & OTel spans to the Aspire Dashboard.
- `samples/ServiceBroker.Net.Aspire/README.md` — Prerequisites, `dotnet run --project AppHost`, testing `POST /orders`, and viewing traces/metrics in the Aspire Dashboard + Broker WebUI.

### Part D — Opt-In OTLP Telemetry Export in `ServiceBroker.Net.Service` (Q1 Option B — Approved)
- Add GA `OpenTelemetry.Extensions.Hosting` and `OpenTelemetry.Exporter.OpenTelemetryProtocol` (plus GA `OpenTelemetry.Instrumentation.AspNetCore` if needed and cleanly warning-free) to `Directory.Packages.props` and `src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj`.
- Wire a focused extension/helper (activated **strictly** when `OTEL_EXPORTER_OTLP_ENDPOINT` is non-empty; zero overhead or behavior change when unset) in `src/ServiceBroker.Net.Service/Program.cs`:
  - Subscribes tracing to `ServiceBrokerDiagnostics.ActivitySourceName` (`"ServiceBroker.Net"`).
  - Subscribes metrics to `ServiceBrokerMetrics.MeterName` (`"ServiceBroker.Net"`).
  - Exports via standard OTLP env vars (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_SERVICE_NAME` defaulting to `servicebroker-service`).
- Add unit tests confirming: (a) no OTel exporter hosted service is registered when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset/whitespace, and (b) OTLP tracing + metrics registration activates cleanly when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
- Update `deploy/helm/servicebroker/values.yaml` (documented commented `otel.endpoint` example) and `samples/ServiceBroker.Net.Aspire/AppHost` (passing OTLP endpoint so the Aspire Dashboard visualizes live broker container traces and metrics end-to-end).

## Verification Gate
1. Helm validation: run `helm lint deploy/helm/servicebroker` and `helm template servicebroker deploy/helm/servicebroker` (both defaults and hardened overrides with `hpa.enabled=true`, `serviceMonitor.enabled=true`, `sql.createSecret=true`); if `helm` is not installed locally, run strict YAML/template static verification script.
2. Observability validation: parse `grafana-dashboard-servicebroker.json` and `prometheus-alerts-servicebroker.yml`, and run an automated cross-check verifying 100% of referenced `servicebroker_*` identifiers exist in the verified 46-instrument inventory (zero invented metrics). Run `promtool check rules` if installed.
3. Aspire validation: run `dotnet build samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`).
4. Main solution sanity: `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`, `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore`, and `dotnet test --configuration Release --no-build --filter TestCategory=Unit` (including the new opt-in OTel registration unit tests).
