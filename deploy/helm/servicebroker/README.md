# ServiceBroker.Net.Service Helm Chart

Production Helm v3 chart for deploying **ServiceBroker.Net.Service** on Kubernetes with separated gRPC (`:5001`) and management (`:5000`) services, non-root hardened pods, zero-DDL `ValidateOnly` startup defaults, `NetworkPolicy` isolation, and opt-in OpenTelemetry OTLP export.

## Prerequisites

- Kubernetes `>= 1.25`
- Helm `>= 3.12`
- An existing SQL Server 2022 / 2025 / Azure SQL Managed Instance database (`COMPATIBILITY_LEVEL >= 160`) with Service Broker enabled (`ENABLE_BROKER`) and topology provisioned for `ValidateOnly` mode (or use `AutoCreate` for disposable dev environments).

## Quick Install

1. Create the SQL connection string secret (never commit plain-text credentials):

```bash
kubectl create namespace messaging
kubectl create secret generic servicebroker-sql \
  --namespace messaging \
  --from-literal=connection-string="Server=sql.example.internal,1433;Database=ServiceBroker;User Id=sb_runtime;Password=<STRONG_PASSWORD>;Encrypt=True;"
```

2. Install the chart with explicit `NetworkPolicy` peers:

```bash
helm install servicebroker ./deploy/helm/servicebroker \
  --namespace messaging \
  -f values-prod.yaml
```

## Upgrade & Uninstall

```bash
helm upgrade servicebroker ./deploy/helm/servicebroker \
  --namespace messaging \
  -f values-prod.yaml

helm uninstall servicebroker --namespace messaging
```

## Zero-DDL `ValidateOnly` & `NetworkPolicy` Isolation

By default this chart enforces:

- `broker.provisioningMode: ValidateOnly` — no DDL permissions required for the runtime SQL login.
- `broker.allowTemporaryEndpointDdl: false`
- `management.enablePayloadInspection: false` — metadata-only redaction in the WebUI and REST API.
- `management.allowAdministrativeDialogCleanup: false`
- Non-root UID/GID `1654`, `readOnlyRootFilesystem: true` (with an `emptyDir` mounted at `/tmp`), `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, and `seccompProfile.type: RuntimeDefault`.
- Separate Kubernetes `Service` resources:
  - `<release>-grpc` (`:5001`, `appProtocol: kubernetes.io/h2c` by default)
  - `<release>-management` (`:5000`, `ClusterIP`)
- `networkPolicy.enabled: true` with zero-trust default deny until peers are explicitly listed:

```yaml
networkPolicy:
  enabled: true
  grpcIngressFrom:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: app-services
  managementIngressFrom:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: platform-ops
  monitoringIngressFrom:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: monitoring
```

> **Note:** When running in Kubernetes, use `port-forward` or an authenticated ops ingress for `:5000`, and keep `security.managementMode` set to `ApiKey`, `OpenIdConnect`, `JwtBearer`, or `ForwardedHeaders` for shared environments.

## Enabling gRPC Mutual TLS (mTLS)

Mount server TLS certificates and the client CA bundle via `extraVolumes` / `extraVolumeMounts`, switch `service.grpcAppProtocol` to `kubernetes.io/tls`, and configure `security.grpcMode: MutualTls`:

```yaml
service:
  grpcAppProtocol: kubernetes.io/tls

security:
  grpcMode: MutualTls

extraVolumes:
  - name: grpc-tls
    secret:
      secretName: servicebroker-grpc-tls

extraVolumeMounts:
  - name: grpc-tls
    mountPath: /etc/servicebroker/tls
    readOnly: true

extraEnv:
  - name: ServiceBroker__Security__Grpc__Tls__CertificatePath
    value: /etc/servicebroker/tls/tls.pfx
  - name: ServiceBroker__Security__Grpc__Tls__CertificatePassword
    valueFrom:
      secretKeyRef:
        name: servicebroker-grpc-tls
        key: pfx-password
  - name: ServiceBroker__Security__Grpc__MutualTls__TrustedCaCertificatePaths__0
    value: /etc/servicebroker/tls/ca.crt
```

## Opt-In OpenTelemetry OTLP & Prometheus Scraping

`ServiceBroker.Net.Service` exports OpenTelemetry traces and metrics **only** when `OTEL_EXPORTER_OTLP_ENDPOINT` is non-empty (zero overhead when unset). It does not expose a built-in `/metrics` HTTP endpoint.

```yaml
otel:
  endpoint: "http://otel-collector.monitoring.svc.cluster.local:4317"
  protocol: "grpc"
  serviceName: "servicebroker-service"
```

Pair with an OpenTelemetry Collector (central deployment or sidecar) configured to expose Prometheus metrics on `:8889/metrics`. Only enable `serviceMonitor.enabled: true` when such a collector sidecar or custom `/metrics` exporter is present. See [deploy/observability/README.md](../../observability/README.md) for collector config, Grafana dashboard, and Prometheus alert rules.

## Verification

```bash
helm lint deploy/helm/servicebroker
helm template servicebroker deploy/helm/servicebroker
helm template servicebroker deploy/helm/servicebroker \
  --set hpa.enabled=true \
  --set serviceMonitor.enabled=true \
  --set sql.createSecret=true \
  --set sql.connectionString="Server=sql;Database=ServiceBroker;Integrated Security=true;" \
  --set otel.endpoint="http://otel-collector:4317" \
  --set otel.protocol="grpc" \
  --set otel.serviceName="servicebroker-service"
```
