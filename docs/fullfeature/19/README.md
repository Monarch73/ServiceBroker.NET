# Feature 19 Specification & Execution Plan: GitHub Discoverability, DevOps Adoption & Legal-Safe Positioning

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/19-github-and-devops-adoption.md`](../19-github-and-devops-adoption.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Breaking-Change Risk:** **None** — zero changes to `protos/servicebroker/v1/broker.proto`, zero changes to the `[sb]` SQL schema (`TopologyModel.CurrentSchemaVersion` stays `3`), and zero public API changes across the 6 packable NuGet libraries (`Abstractions`, `Client`, `Testing`, `Outbox.Abstractions`, `EntityFrameworkCore`, `Sagas`).
- **Legal / Trademark Safety:** Zero third-party broker or framework trademarks (`RabbitMQ`, `MassTransit`, `Automatonymous`, `Kafka`, `NServiceBus`, `Rebus`, `Wolverine`, `Azure Service Bus`) in project/package names, GitHub Topics, NuGet `<PackageTags>`, badges, logos, XML docs, UI strings, Helm/Observability artifacts, or hero copy. Lead positively with ServiceBroker.NET's own MIT-licensed architecture. Only `docs/migration-from-amqp-brokers.md` may contain neutral factual mapping + the standard 1-line trademark disclaimer.
- **Line Endings & Style:** UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, zero trailing whitespace (except Markdown line-break spaces per `.editorconfig`), single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`.

---

## 1. Goal & Scope

Close every GitHub discoverability, visual proof, operational artifact, CI/supply-chain trust, and benchmark credibility gap for **ServiceBroker.NET** so DevOps/SRE evaluators and `.NET` architects can discover, evaluate, deploy, monitor, and benchmark the platform cleanly with zero trademark exposure.

### In Scope (Automated Repository Deliverables)
- **CI, Release Hygiene, Security & Supply-Chain Hardening (Wave 1):**
  - New `.github/workflows/ci.yml` running formatting, `Release` build (`TreatWarningsAsErrors`), unit tests (`ArchitectureGuardTests` + 908+ unit tests), and real SQL Server Testcontainers integration tests on `push`/`pull_request` to `main`.
  - Fix GitHub `Latest` release drift by adding `--latest=false` (only when `IS_PRERELEASE != "true"`) to all 5 NuGet publish workflows (`publish-nuget.yml`, `publish-testing-nuget.yml`, `publish-sagas-nuget.yml`, `publish-outbox-nuget.yml`, `publish-efcore-nuget.yml`) and explicit `--latest` on non-prerelease `service/v*` releases in `publish-service-docker.yml`.
  - Upgrade `src/ServiceBroker.Net.Service/Dockerfile` (`--platform=$BUILDPLATFORM` fast native cross-compile) and `.github/workflows/publish-service-docker.yml` for multi-arch (`linux/amd64,linux/arm64`) GHCR images, BuildKit SPDX SBOM + provenance attestations, and Cosign keyless signing (OIDC).
  - Add root `SECURITY.md` (private vulnerability reporting, supported versions, default security posture, Cosign/SLSA verification commands).
  - Add `docs/github-metadata-checklist.md` separating manual/`gh` CLI GitHub UI metadata actions from committed repo deliverables.
- **Production DevOps Pack (Wave 2):**
  - Production Helm v3 chart at `deploy/helm/servicebroker/` (`Deployment`, separate gRPC `:5001` & Management `:5000` `Service`s, `/health/live` & `/health/ready` probes, `PodDisruptionBudget`, `HPA`, `NetworkPolicy` isolating `:5000` from app namespaces, non-root `securityContext` UID `1654` + read-only root filesystem, `Secret` wiring, optional Prometheus Operator `ServiceMonitor`, `NOTES.txt`, `README.md`).
  - Observability pack at `deploy/observability/`: pre-built Grafana dashboard JSON (`grafana-dashboard-servicebroker.json`), Prometheus alert rules (`prometheus-alerts-servicebroker.yml`), OTel Collector sample config (`otel-collector-config.example.yml`), and `README.md`, 100% grounded in verified `servicebroker.*` OTel metrics and exact Prometheus OTel naming conventions.
  - Standalone `.NET Aspire` sample at `samples/ServiceBroker.Net.Aspire/` (isolated `ServiceBroker.Net.Aspire.slnx` + `Directory.Build.props`) wiring SQL Server (with `ENABLE_BROKER` creation script), `ghcr.io/monarch73/servicebroker.net:6.0.4`, a Minimal API publisher, a worker consumer (referencing published `6.0.4` NuGet packages), and Aspire OTel Dashboard subscribing to `ServiceBroker.Net` traces and metrics.
- **Reproducible 1-Command Benchmarks (Wave 3):**
  - Additive, non-production `POST /api/testbench/benchmark/run` endpoint (`TestBenchBenchmarkRunner` + DTOs) in `ServiceBroker.Net.TestBench` + unit tests in `ServiceBroker.Net.Tests`.
  - 1-command runner scripts (`benchmarks/run-benchmarks.ps1`, `benchmarks/run-benchmarks.sh`, `benchmarks/docker-compose.benchmark.yml`) supporting single-node (`Batch=1`, `Batch=10`) and 2-replica `ServiceBroker.Net.Service` runs with steady-state memory capture (`docker stats`).
  - Execute real benchmark run on local Docker hardware and publish dated, reproducible results + hardware/SQL Server spec in `docs/benchmarks.md`.
- **Live Browser Visual Capture & Social Preview (Wave 4):**
  - Spin up disposable local SQL Server + `ServiceBroker.Net.Service` populated strictly with synthetic demo data (`orders`, `billing`, `shared-errors`, `tmp-cache-sync-*`), drive headed Chrome via `chrome-devtools` MCP (`1440x900`), verify `0` console/CSP errors and zero secrets, and capture 3 compressed dark-mode screenshots under `docs/assets/` (`webui-overview-topology.png`, `webui-dlq-selective.png`, `webui-rbac-auth.png`).
  - Render a pixel-crisp `1280x640` trademark-free Social Preview image to `docs/assets/social-preview.png` for manual upload in GitHub Settings.
- **Documentation, Scannable Landing Page, Package READMEs & Migration Guide (Wave 5):**
  - Streamline root `README.md` (~250–320 lines): hero + CI, GHCR, and all 6 NuGet badges + 3-line MIT pitch + Mermaid diagram + dark-mode WebUI screenshots + Architectural Comparison Table + *"When to Choose / When Not to Choose"* + concise Quickstart + dated Benchmarks summary + curated doc links.
  - Extract bulky reference tables cleanly into `docs/configuration-and-security-reference.md` and `docs/developer-guide.md` (zero lost documentation).
  - Author neutral `docs/migration-from-amqp-brokers.md` with factual pattern mapping and the exact 1-line trademark disclaimer.
  - Update all 6 `src/*/README.md` files (removing stale "Upcoming NuGet package" banners from `Outbox.Abstractions`, `Sagas`, `EntityFrameworkCore`, `Abstractions`, and `Testing`, replacing with direct `dotnet add package` and live NuGet.org links).
- **Release Gate, Artifact Validation & Parallel Dual Review (Wave 6):**
  - Release build, all 6 `.nupkg` validation audit, 908+ unit tests, Helm/Prometheus/Grafana/Aspire/Benchmark validation, trademark/broken-link/UTF-8/LF hygiene audit, parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure.

### Out of Scope (External GitHub UI / `gh` CLI Actions — Documented in `docs/github-metadata-checklist.md`)
- Modifying live GitHub repository settings directly during local code waves (Topics, About description, enabling Discussions, enabling Private Vulnerability Reporting, switching live `service/v6.0.4` release to `Latest`, uploading `docs/assets/social-preview.png` via GitHub Web UI, and confirming GHCR package public visibility). Exact `gh` CLI commands and UI steps are provided in `docs/github-metadata-checklist.md` for user execution post-merge.
- Publishing new NuGet package versions (all 6 packages are already published at `v6.0.4`).
- Wire protocol (`broker.proto`), `[sb]` SQL schema, or core library public API changes.

---

## 2. Acceptance Criteria (`AC-1` – `AC-18`)

1. **AC-1 (Public CI Workflow):** `.github/workflows/ci.yml` triggers on `push`/`pull_request` to `main` and `workflow_dispatch`, uses least-privilege `contents: read` and SHA-pinned actions, pins `.NET 10` via `global.json`, runs `dotnet format --verify-no-changes`, `Release` build (`TreatWarningsAsErrors`), `TestCategory=Unit` (including `ArchitectureGuardTests`), and `TestCategory=Integration` (SQL Server Testcontainers), and is linked by a CI badge in `README.md`.
2. **AC-2 (`Latest` Release Hygiene):** All 5 NuGet publish workflows (`publish-nuget.yml`, `publish-testing-nuget.yml`, `publish-sagas-nuget.yml`, `publish-outbox-nuget.yml`, `publish-efcore-nuget.yml`) pass `--latest=false` on `gh release create` when `IS_PRERELEASE != "true"`, while `publish-service-docker.yml` passes `--latest` for non-prerelease `service/v*` releases so the broker service stays GitHub's `Latest` release.
3. **AC-3 (Multi-Arch Container, SBOM & Cosign Signing):** `src/ServiceBroker.Net.Service/Dockerfile` uses `FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build` and non-root `USER $APP_UID`. `publish-service-docker.yml` configures QEMU + Buildx for `linux/amd64,linux/arm64`, emits BuildKit SPDX SBOM (`sbom: true`) + provenance (`provenance: mode=max`), signs pushed digests with keyless Cosign (`cosign sign --yes`), pins all new actions (`docker/setup-qemu-action`, `sigstore/cosign-installer`) to 40-char commit SHAs verified live via `git ls-remote --tags`, and documents `cosign verify` in release notes and `SECURITY.md`.
4. **AC-4 (Root `SECURITY.md`):** Root `SECURITY.md` documents private vulnerability reporting (GitHub Security Advisories), supported versions (`v6.x` NuGet & `service/v6.x` GHCR), default security posture (gRPC & Management auth modes, RBAC, metadata-only payload redaction, strict SHA-256 CSP, least-privilege zero-DDL `sb_service_runtime` SQL role, non-root UID `1654`), and Cosign/SLSA image verification commands.
5. **AC-5 (Production Helm Chart):** `deploy/helm/servicebroker/` is a valid Helm v3 chart (`Chart.yaml`, `values.yaml`, `templates/*`) defining `Deployment`, separate gRPC (`:5001`) and Management (`:5000`) `Service`s, `/health/live` & `/health/ready` & startup probes, `PodDisruptionBudget`, optional `HPA`, `NetworkPolicy` isolating `:5000` from application namespaces, non-root `securityContext` (`runAsUser: 1654`, `readOnlyRootFilesystem: true`, `/tmp` `emptyDir`, `drop: ["ALL"]`), `Secret`-backed `ConnectionStrings__ServiceBroker`, optional `ServiceMonitor`, and strictly real verified `ServiceBroker__*` env vars. Passes `helm lint` + `helm template` across default and hardened value overlays (or YAML schema validation when `helm` is absent).
6. **AC-6 (Verified Grafana Dashboard & Prometheus Alerts):** Every metric and label referenced in `deploy/observability/grafana-dashboard-servicebroker.json` and `deploy/observability/prometheus-alerts-servicebroker.yml` maps 1-to-1 to a verified instrument in `ServiceBrokerMetrics.cs`, `ServiceBrokerOutboxMetrics.cs`, or `ServiceBrokerSagaMetrics.cs` using exact OpenTelemetry-to-Prometheus naming (`_total`, `_milliseconds_bucket`, `UpDownCounter` without `_total`, underscored tags). Zero invented metrics. Dashboard JSON parses cleanly with valid Grafana schema (`schemaVersion >= 39`), and Prometheus rules parse cleanly with valid PromQL syntax (`promtool check rules` if available, plus automated metric-cross-check script).
7. **AC-7 (Isolated `.NET Aspire` Sample):** `samples/ServiceBroker.Net.Aspire/` is self-contained outside `ServiceBroker.Net.slnx` (own `.slnx` and `Directory.Build.props`), uses `net10.0` / C# `14.0` / `TreatWarningsAsErrors=true`, wires SQL Server with an `ENABLE_BROKER` database creation script, `ghcr.io/monarch73/servicebroker.net:6.0.4`, a Minimal API publisher, an `IConsumer<T>` worker referencing published `ServiceBroker.Net.Client` `6.0.4`, and Aspire OTel Dashboard subscribing to `"ServiceBroker.Net"` traces & metrics. Builds cleanly with `0` warnings and `0` errors.
8. **AC-8 (Reproducible 1-Command Benchmark Runner):** `ServiceBroker.Net.TestBench` exposes `POST /api/testbench/benchmark/run` measuring sustained `msg/s` and `p50`/`p95`/`p99`/`max` E2E latency with zero changes to core libraries or NuGet packages (covered by unit tests in `ServiceBroker.Net.Tests`). Wrapper scripts (`benchmarks/run-benchmarks.ps1` & `.sh` + `benchmarks/docker-compose.benchmark.yml`) run single-node (`Batch=1`, `Batch=10`) and 2-replica `Service` scenarios and capture steady-state `ServiceBroker.Net.Service` memory.
9. **AC-9 (Dated Published Benchmark Results):** Real benchmark execution results (never fabricated, zero competitor numbers) with exact date, CPU/RAM/OS, SQL Server edition, payload size, concurrency, and batch size are recorded in `docs/benchmarks.md` and summarized in `README.md`.
10. **AC-10 (Live Browser Dark-Mode Screenshots & Social Preview):** Via headed Chrome DevTools MCP against a disposable local SQL Server + `ServiceBroker.Net.Service` with synthetic demo data (`orders`, `billing`, `shared-errors`, `tmp-cache-sync-*`), 3 dark-mode screenshots (`webui-overview-topology.png`, `webui-dlq-selective.png`, `webui-rbac-auth.png`) plus `social-preview.png` (`1280x640`) are captured via `take_screenshot` with absolute `filePath` under `docs/assets/`, each visually inspected via `read_file`, `< 300 KB` (target `< 250 KB`), with `0` console errors, `0` CSP violations, and zero real secrets/hostnames.
11. **AC-11 (Scannable Landing Page & Extracted Reference Docs):** Root `README.md` is streamlined to ~250–320 lines featuring hero, CI/GHCR/all-6-NuGet badges, 3-line MIT pitch, Mermaid diagram, WebUI screenshots, Architectural Comparison Table, honest *"When to Choose / When Not to Choose"*, concise Quickstart, dated Benchmarks summary, and links to extracted `docs/configuration-and-security-reference.md` and `docs/developer-guide.md` with zero lost reference material.
12. **AC-12 (Neutral Migration Guide):** `docs/migration-from-amqp-brokers.md` provides a neutral, factual mapping of common `.NET` messaging patterns (`IBus`, `IConsumer<T>`, `ConsumerDefinition<T>`, `UseKillSwitch`, `Fault<T>`, `ITestHarness`, EF Core Outbox, Sagas/State Machines) to ServiceBroker.NET idioms and ends with the exact standard 1-line trademark notice.
13. **AC-13 (All 6 Package READMEs Updated):** `src/{Abstractions,Client,Testing,Outbox.Abstractions,Sagas,EntityFrameworkCore}/README.md` contain zero stale "Upcoming NuGet package" banners or `<ProjectReference>` workarounds and use direct `dotnet add package` commands + live `nuget.org/packages/...` links.
14. **AC-14 (Strict Legal / Trademark Hygiene):** Automated scan confirms **zero** third-party trademarks (`RabbitMQ`, `MassTransit`, `Automatonymous`, `Kafka`, `NServiceBus`, `Rebus`, `Wolverine`, `Azure Service Bus`) across all created/modified files (`README.md`, `src/*/README.md`, `Directory.Build.props`, `src/*/*.csproj`, `deploy/`, `samples/`, `benchmarks/`, `.github/`, `SECURITY.md`, `docs/configuration-and-security-reference.md`, `docs/developer-guide.md`, `docs/benchmarks.md`, `docs/github-metadata-checklist.md`), with `docs/migration-from-amqp-brokers.md` as the sole neutral exception carrying the mandatory disclaimer.
15. **AC-15 (Zero Broken Relative Links & Cross-Platform Hygiene):** Automated check confirms `0` broken relative Markdown links/image paths across root `README.md`, `SECURITY.md`, `src/*/README.md`, `docs/*.md`, `deploy/**/README.md`, `benchmarks/README.md`, and `samples/**/README.md`, plus pure UTF-8 (no BOM), LF (`\n`, zero CRLF), and single trailing LF on every added/modified text file.
16. **AC-16 (GitHub Metadata Runbook Separation):** `docs/github-metadata-checklist.md` lists exact `gh` CLI commands (Topics, About box, `service/v6.0.4 --latest`, Discussions) and Web UI steps (Social Preview `docs/assets/social-preview.png`, Private Vulnerability Reporting, GHCR public visibility).
17. **AC-17 (Zero Regressions & 6-Package Boundary Audit):** `ServiceBroker.Net.slnx` passes `dotnet format --verify-no-changes`, `Release` build (`0 Warning(s), 0 Error(s)`), all 6 `.nupkg` pack & `.nuspec` boundary checks (confirming `TestBench` never leaks into any library), and `908+` `TestCategory=Unit` tests (including `ArchitectureGuardTests`).
18. **AC-18 (Parallel Dual Review & Status Closure):** Parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major); `docs/fullfeature/19/README.md`, `docs/fullfeature/19-github-and-devops-adoption.md`, and `docs/fullfeature/README.md` are marked Done.

---

## 3. Architectural Decisions & Trade-Offs (`D1` – `D10`)

### D1. Keep `ServiceBroker.Net.Service` as GitHub `Latest` Release
- All 5 NuGet workflows (`publish-nuget.yml`, `publish-testing-nuget.yml`, `publish-sagas-nuget.yml`, `publish-outbox-nuget.yml`, `publish-efcore-nuget.yml`) add `--latest=false` to `gh release create` strictly when `IS_PRERELEASE != "true"` (avoiding combining `--prerelease` with `--latest=false`).
- `publish-service-docker.yml` passes `--latest` when `IS_PRERELEASE != "true"`.
- One-time `gh release edit service/v6.0.4 --latest` in `docs/github-metadata-checklist.md` corrects the currently displayed `Latest` release immediately.

### D2. CI Workflow Scope & Runner Cost Discipline
- `.github/workflows/ci.yml` splits into two sequential jobs:
  1. `build-and-unit-tests` (~2 min): format verification + Release build (`TreatWarningsAsErrors`) + `TestCategory=Unit` (908+ tests incl. `ArchitectureGuardTests`).
  2. `sql-integration-tests` (`needs: build-and-unit-tests`): `TestCategory=Integration` using Dockerized `Testcontainers.MsSql` on `ubuntu-latest` (fails fast if unit tests break, saving runner minutes).
- `TestCategory=E2E` and `TestCategory=Performance` stay manual/release-gate to keep PR feedback fast (< 6 min).

### D3. OpenTelemetry Metrics Export Path for `ServiceBroker.Net.Service` *(Approved: Option B)*
- **Live Fact:** `ServiceBroker.Net.Service.csproj` currently references zero `OpenTelemetry.*` packages and exposes no `/metrics` route; all 46 instruments emit via `System.Diagnostics.Metrics.Meter("ServiceBroker.Net", "2.0.0")`.
- **Approved Decision (Option B — Opt-In OTLP Export in `ServiceBroker.Net.Service/Program.cs`):** Add GA `OpenTelemetry.Extensions.Hosting` + `OpenTelemetry.Exporter.OpenTelemetryProtocol` (plus ASP.NET Core / Runtime instrumentation if GA and clean) to `ServiceBroker.Net.Service` activated strictly when `OTEL_EXPORTER_OTLP_ENDPOINT` is non-empty (zero overhead/behavior change when unset). Subscribes to `ServiceBrokerDiagnostics.ActivitySourceName` and `ServiceBrokerMetrics.MeterName`, enabling end-to-end Producer -> Broker Container -> Consumer traces and metrics in `.NET Aspire` and OTel Collectors out of the box. `deploy/observability/` continues to ship `otel-collector-config.example.yml` (OTLP gRPC/HTTP receiver -> Prometheus exporter on `:8889/metrics`), and Helm `ServiceMonitor` remains `enabled: false` by default with clear collector/sidecar setup docs.

### D4. Multi-Arch Docker Builds (`--platform=$BUILDPLATFORM`), SBOM & Cosign
- Update `src/ServiceBroker.Net.Service/Dockerfile` stage 1 to `FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build` so Roslyn/MSBuild/Grpc.Tools compile natively on the `amd64` GitHub runner without slow/flaky QEMU SDK emulation; stage 2 (`FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final`) targets `linux/amd64` and `linux/arm64` cleanly (`ServiceBroker.Net.Service` is framework-dependent IL with managed unix SNI in `Microsoft.Data.SqlClient`).
- In `publish-service-docker.yml`: add `docker/setup-qemu-action`, `platforms: linux/amd64,linux/arm64`, `sbom: true`, `provenance: mode=max` on push, keep existing `actions/attest-build-provenance`, and add `sigstore/cosign-installer` + `cosign sign --yes "${IMAGE_NAME}@${DIGEST}"` using existing `id-token: write`. All actions pinned to 40-char commit SHAs verified live via `git ls-remote --tags`.

### D5. Helm Chart Security & Runtime Fidelity (`deploy/helm/servicebroker/`)
- Mirrors exact `ServiceBroker.Net.Service` behavior:
  - Separate `Service` manifests for gRPC (`:5001`, `appProtocol: kubernetes.io/h2c` or `tls`) and Management (`:5000`, `ClusterIP`).
  - `NetworkPolicy` isolates `:5000` strictly to ops/monitoring namespaces while allowing `:5001` from app namespaces.
  - Non-root UID/GID `1654` (`$APP_UID`), `readOnlyRootFilesystem: true` with `/tmp` `emptyDir`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `seccompProfile: RuntimeDefault`.
  - Default `ServiceBroker__ProvisioningMode=ValidateOnly`, `EnablePayloadInspection=false`, `AllowAdministrativeDialogCleanup=false`, `AllowTemporaryEndpointDdl=false`.
  - `ConnectionStrings__ServiceBroker` injected via Kubernetes `Secret` (`existingSecret` default so `helm lint` / `helm template` succeed without committing dummy passwords).

### D6. `.NET Aspire` Sample Isolation (`samples/ServiceBroker.Net.Aspire/`)
- **Decision:** Keep completely **outside** `ServiceBroker.Net.slnx` with its own `ServiceBroker.Net.Aspire.slnx` and standalone `Directory.Build.props` (no parent import, `net10.0`, C# `14.0`, `Nullable=enable`, `TreatWarningsAsErrors=true`).
- **Rationale:** Prevents Aspire AppHost SDK & OTel packages from bloating root `Directory.Packages.props` / CI restores / MinVer versioning, and makes the sample copy-pasteable by external adopters using live NuGet packages (`ServiceBroker.Net.Client` `6.0.4`, `ServiceBroker.Net.Abstractions` `6.0.4`) and `ghcr.io/monarch73/servicebroker.net:6.0.4`.
- **SQL Server `ENABLE_BROKER` Gotcha:** Aspire's `AddSqlServer(...).AddDatabase("ServiceBroker")` creates a database with Service Broker disabled by default; `AppHost` MUST attach `.WithCreationScript(...)` running `IF DB_ID(N'ServiceBroker') IS NULL CREATE DATABASE [ServiceBroker]; ALTER DATABASE [ServiceBroker] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;`.

### D7. Reproducible Benchmarks via Additive `TestBench` Endpoint
- Add `POST /api/testbench/benchmark/run` in `ServiceBroker.Net.TestBench` (`TestBenchBenchmarkRunner`, `BenchmarkRunRequest`, `BenchmarkRunResponse`, `BenchmarkMessage`, `BenchmarkLatencyStats` — strictly one type per file, file-scoped namespaces, XML docs).
- Uses a dedicated pre-allocated `double[]` latency array + `Stopwatch.GetTimestamp()` ticks inside `BenchmarkMessage` (avoiding `TestBenchClientOrchestrator`'s unbounded `ConcurrentQueue` and `500`-message cap), with strict validation bounds (`MessageCount: 100..100_000`, `WarmupCount: 0..10_000`, `PayloadBytes: 64..65_536`, `ProducerConcurrency: 1..32`, `ConsumerConcurrency: 1..32`, `SendBatchSize: 1..100`, `ReceiveBatchSize: 1..100`).
- Wrapper scripts (`benchmarks/run-benchmarks.ps1` and `.sh`) orchestrate disposable `benchmarks/docker-compose.benchmark.yml` (supporting both single-node `1x Service` and `--profile multi-replica` `2x Service`), capture steady-state `ServiceBroker.Net.Service` memory via `docker stats --no-stream`, and emit JSON + Markdown summaries.

### D8. Headed Chrome DevTools MCP Visual Capture (`docs/assets/`)
- Spin up a disposable local SQL Server container + local `ServiceBroker.Net.Service` seeded exclusively with synthetic demo names (`orders` with `DeadLetterEndpoint: "shared-errors"`, `billing`, `shared-errors`, ephemeral `tmp-cache-sync-*`, synthetic DLQ & scheduled messages).
- Capture 3 dark-mode screenshots at `1440x900` via `chrome-devtools` MCP `take_screenshot` with absolute `filePath` (`pageId` required) into `docs/assets/` (`webui-overview-topology.png`, `webui-dlq-selective.png`, `webui-rbac-auth.png`) plus render a crisp vector-based `1280x640` `docs/assets/social-preview.png` from a temporary HTML template (deleted after capture) at exact `1280x640` viewport.
- Visually inspect every saved PNG via `read_file` to confirm crisp contrast, exact dimensions, `< 300 KB` per asset, zero clipped text, and zero leaked hostnames/tokens; confirm `0` console errors, `0` CSP violations, and `0` inline handlers.

### D9. Scannable Landing Page + Zero-Data-Loss Reference Extraction
- Streamline root `README.md` (~250–320 lines) to focus on value proposition, visual proof, architectural comparison, honest *"When to Choose / When Not to Choose"*, 2-minute Quickstart, dated benchmarks, and doc navigation.
- Move bulky env-var tables, Management API/RBAC/gRPC ACL reference, and full SDK tutorials intact into `docs/configuration-and-security-reference.md` and `docs/developer-guide.md`.
- Update all 6 `src/*/README.md` files to remove stale "Upcoming NuGet package" notices and link to live NuGet.org pages.

### D10. Clean-Room Legal & Trademark Boundary
- Only `docs/migration-from-amqp-brokers.md` may reference third-party broker/framework names in neutral factual pattern mappings, always closing with the standard 1-line trademark disclaimer.
- Enforced by an automated PowerShell/bash trademark audit in Wave 5 & Wave 6 across all touched/new files and package metadata.

---

## 4. Verified OpenTelemetry & Prometheus Metric Inventory (46 Real Instruments)

All 46 instruments emit on `Meter("ServiceBroker.Net", "2.0.0")`. Prometheus names follow the OpenTelemetry-to-Prometheus specification (`.` -> `_`, `{annotation}` units stripped, `ms` -> `_milliseconds`, `Counter` adds `_total`, `Histogram` adds `_bucket`/`_sum`/`_count`, `UpDownCounter` has **no** `_total`).

### 4.1 Core Broker & Client Metrics (`ServiceBrokerMetrics.cs` — 32 Instruments)

| OTel Instrument Name | Type | Unit | Verified Tags | Prometheus Metric Name |
| :--- | :--- | :--- | :--- | :--- |
| `servicebroker.messages.sent` | `Counter` | `{message}` | `messaging.destination.name`, `servicebroker.component` | `servicebroker_messages_sent_total` |
| `servicebroker.messages.published` | `Counter` | `{message}` | `servicebroker.message_type`, `servicebroker.component` | `servicebroker_messages_published_total` |
| `servicebroker.messages.scheduled` | `Counter` | `{message}` | `messaging.destination.name`, `servicebroker.component` | `servicebroker_messages_scheduled_total` |
| `servicebroker.messages.schedule_dispatched` | `Counter` | `{message}` | `messaging.destination.name` | `servicebroker_messages_schedule_dispatched_total` |
| `servicebroker.messages.schedule_cancelled` | `Counter` | `{message}` | `servicebroker.component` | `servicebroker_messages_schedule_cancelled_total` |
| `servicebroker.publish.unsubscribed` | `Counter` | `{message}` | `servicebroker.message_type` | `servicebroker_publish_unsubscribed_total` |
| `servicebroker.messages.received` | `Counter` | `{message}` | `messaging.destination.name`, `servicebroker.component` | `servicebroker_messages_received_total` |
| `servicebroker.messages.consumed` | `Counter` | `{message}` | `messaging.destination.name`, `servicebroker.outcome`, `servicebroker.component` | `servicebroker_messages_consumed_total` |
| `servicebroker.messages.retried` | `Counter` | `{message}` | `messaging.destination.name`, `servicebroker.retry_tier` | `servicebroker_messages_retried_total` |
| `servicebroker.messages.dead_lettered` | `Counter` | `{message}` | `messaging.destination.name`, `servicebroker.dlq.reason` | `servicebroker_messages_dead_lettered_total` |
| `servicebroker.queue.disabled` | `Counter` | `{event}` | `messaging.destination.name` | `servicebroker_queue_disabled_total` |
| `servicebroker.dialog.errors` | `Counter` | `{event}` | `messaging.destination.name` | `servicebroker_dialog_errors_total` |
| `servicebroker.poison.quarantined` | `Counter` | `{message}` | `messaging.destination.name` | `servicebroker_poison_quarantined_total` |
| `servicebroker.leases.expired` | `Counter` | `{event}` | `messaging.destination.name` | `servicebroker_leases_expired_total` |
| `servicebroker.grpc.streams.active` | `UpDownCounter` | `{stream}` | `messaging.destination.name`, `servicebroker.component` | `servicebroker_grpc_streams_active` |
| `servicebroker.sql.workers.active` | `UpDownCounter` | `{worker}` | `messaging.destination.name` | `servicebroker_sql_workers_active` |
| `servicebroker.message.process.duration` | `Histogram` | `ms` | `messaging.destination.name`, `servicebroker.outcome`, `servicebroker.component` | `servicebroker_message_process_duration_milliseconds_bucket` |
| `servicebroker.batch.size` | `Histogram` | `{message}` | `messaging.destination.name`, `servicebroker.batch.completion_mode`, `servicebroker.outcome`, `servicebroker.component` | `servicebroker_batch_size_bucket` |
| `servicebroker.batch.process.duration` | `Histogram` | `ms` | `messaging.destination.name`, `servicebroker.batch.completion_mode`, `servicebroker.outcome`, `servicebroker.component` | `servicebroker_batch_process_duration_milliseconds_bucket` |
| `servicebroker.sql.receive.batch_size` | `Histogram` | `{message}` | `messaging.destination.name` | `servicebroker_sql_receive_batch_size_bucket` |
| `servicebroker.auth.attempts` | `Counter` | `{attempt}` | `servicebroker.auth.scheme`, `servicebroker.auth.outcome` | `servicebroker_auth_attempts_total` |
| `servicebroker.authz.denied` | `Counter` | `{event}` | `servicebroker.acl.operation`, `servicebroker.auth.scheme` | `servicebroker_authz_denied_total` |
| `servicebroker.kill_switch.transitions` | `Counter` | `{transition}` | `messaging.destination.name`, `servicebroker.resilience.state` | `servicebroker_kill_switch_transitions_total` |
| `servicebroker.circuit_breaker.transitions` | `Counter` | `{transition}` | `messaging.destination.name`, `servicebroker.resilience.state` | `servicebroker_circuit_breaker_transitions_total` |
| `servicebroker.circuit_breaker.rejected` | `Counter` | `{message}` | `messaging.destination.name` | `servicebroker_circuit_breaker_rejected_total` |
| `servicebroker.rate_limit.wait.duration` | `Histogram` | `ms` | `messaging.destination.name` | `servicebroker_rate_limit_wait_duration_milliseconds_bucket` |
| `servicebroker.faults.published` | `Counter` | `{fault}` | `messaging.destination.name`, `servicebroker.component` | `servicebroker_faults_published_total` |
| `servicebroker.observers.errors` | `Counter` | `{error}` | `servicebroker.observer.kind` | `servicebroker_observers_errors_total` |
| `servicebroker.temporary_endpoints.active` | `UpDownCounter` | `{endpoint}` | *(none)* | `servicebroker_temporary_endpoints_active` |
| `servicebroker.temporary_endpoints.created` | `Counter` | `{endpoint}` | *(none)* | `servicebroker_temporary_endpoints_created_total` |
| `servicebroker.temporary_endpoints.removed` | `Counter` | `{endpoint}` | `servicebroker.temporary.reason` | `servicebroker_temporary_endpoints_removed_total` |
| `servicebroker.temporary_endpoints.reap_deferred` | `Counter` | `{event}` | *(none)* | `servicebroker_temporary_endpoints_reap_deferred_total` |

### 4.2 Outbox & Inbox Metrics (`ServiceBrokerOutboxMetrics.cs` — 7 Instruments)

| OTel Instrument Name | Type | Unit | Verified Tags | Prometheus Metric Name |
| :--- | :--- | :--- | :--- | :--- |
| `servicebroker.outbox.enqueued` | `Counter` | `{message}` | `servicebroker.outbox.operation` | `servicebroker_outbox_enqueued_total` |
| `servicebroker.outbox.delivered` | `Counter` | `{message}` | `servicebroker.outbox.operation` | `servicebroker_outbox_delivered_total` |
| `servicebroker.outbox.delivery_failures` | `Counter` | `{message}` | `servicebroker.outbox.operation` | `servicebroker_outbox_delivery_failures_total` |
| `servicebroker.inbox.processed` | `Counter` | `{message}` | `messaging.destination.name` | `servicebroker_inbox_processed_total` |
| `servicebroker.inbox.duplicates_skipped` | `Counter` | `{message}` | `messaging.destination.name` | `servicebroker_inbox_duplicates_skipped_total` |
| `servicebroker.inbox.purged` | `Counter` | `{row}` | *(none)* | `servicebroker_inbox_purged_total` |
| `servicebroker.outbox.purged` | `Counter` | `{row}` | *(none)* | `servicebroker_outbox_purged_total` |

### 4.3 Saga Metrics (`ServiceBrokerSagaMetrics.cs` — 7 Instruments)

| OTel Instrument Name | Type | Unit | Verified Tags | Prometheus Metric Name |
| :--- | :--- | :--- | :--- | :--- |
| `servicebroker.sagas.started` | `Counter` | `{saga}` | `servicebroker.saga.machine`, `servicebroker.saga.event` | `servicebroker_sagas_started_total` |
| `servicebroker.sagas.transitions` | `Counter` | `{transition}` | `servicebroker.saga.machine`, `servicebroker.saga.event`, `servicebroker.saga.state.from`, `servicebroker.saga.state.to` | `servicebroker_sagas_transitions_total` |
| `servicebroker.sagas.finalized` | `Counter` | `{saga}` | `servicebroker.saga.machine` | `servicebroker_sagas_finalized_total` |
| `servicebroker.sagas.concurrency_conflicts` | `Counter` | `{conflict}` | `servicebroker.saga.machine` | `servicebroker_sagas_concurrency_conflicts_total` |
| `servicebroker.sagas.stale_schedules_ignored` | `Counter` | `{message}` | `servicebroker.saga.machine`, `servicebroker.saga.event` | `servicebroker_sagas_stale_schedules_ignored_total` |
| `servicebroker.sagas.unhandled_events` | `Counter` | `{event}` | `servicebroker.saga.machine`, `servicebroker.saga.state.from`, `servicebroker.saga.event` | `servicebroker_sagas_unhandled_events_total` |
| `servicebroker.sagas.duration` | `Histogram` | `ms` | `servicebroker.saga.machine`, `servicebroker.saga.event`, `servicebroker.saga.outcome` | `servicebroker_sagas_duration_milliseconds_bucket` |

---

## 5. Execution Rules, 6-Wave Plan & Risk Matrix

1. **Sequential Execution (`Workspace: "inherit"`):** Waves 1–3 and Wave 5 execute via `dotnet-implementer` in `Workspace: "inherit"`. *(Waves 1, 2, and 3 touch disjoint directories and are logically independent, but run sequentially per repository execution policy to keep every wave gate clean.)*
2. **Dependency Order:** Wave 3 (Benchmarks) and Wave 4 (Live Browser Visual Capture) run **before** Wave 5 (Documentation & READMEs) so `README.md` embeds real dated benchmark results and real captured `docs/assets/*.png` images verified by Wave 5's broken-link check.
3. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Executor | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-ci-release-hygiene-security-and-container-hardening.md`](./wave-1-ci-release-hygiene-security-and-container-hardening.md) | `dotnet-implementer` | `.github/workflows/ci.yml`, `--latest=false` on 5 NuGet workflows, multi-arch + SBOM + Cosign in `publish-service-docker.yml`, `$BUILDPLATFORM` `Dockerfile`, root `SECURITY.md`, `docs/github-metadata-checklist.md`. | YAML validation + live SHA check + Format + Build + Unit |
| **Wave 2** | [`wave-2-helm-chart-observability-pack-and-aspire-sample.md`](./wave-2-helm-chart-observability-pack-and-aspire-sample.md) | `dotnet-implementer` | `deploy/helm/servicebroker/` Helm chart, `deploy/observability/` Grafana JSON + Prometheus alerts + OTel collector example, `samples/ServiceBroker.Net.Aspire/` standalone `.NET 10` Aspire solution. | Helm lint/template + Prom/Grafana schema & metric check + Aspire Build + Solution Build/Unit |
| **Wave 3** | [`wave-3-testbench-benchmarks-and-methodology.md`](./wave-3-testbench-benchmarks-and-methodology.md) | `dotnet-implementer` | Additive `POST /api/testbench/benchmark/run` + unit tests, `benchmarks/run-benchmarks.{ps1,sh}` + `docker-compose.benchmark.yml`, live benchmark run, `docs/benchmarks.md`. | Format + Build + Unit + Live 1-command benchmark execution |
| **Wave 4** | [`wave-4-webui-visual-capture-and-social-preview.md`](./wave-4-webui-visual-capture-and-social-preview.md) | Orchestrator + Chrome DevTools MCP (headed) | Disposable local SQL Server + synthetic demo `ServiceBroker.Net.Service`; capture 3 dark-mode WebUI screenshots + `1280x640` `social-preview.png` under `docs/assets/`; zero console/CSP errors. | Visual inspection (`read_file`) + asset size (< 300 KB) + clean teardown |
| **Wave 5** | [`wave-5-documentation-readmes-and-migration-guide.md`](./wave-5-documentation-readmes-and-migration-guide.md) | `dotnet-implementer` | Streamline root `README.md`, extract `docs/configuration-and-security-reference.md` & `docs/developer-guide.md`, author neutral `docs/migration-from-amqp-brokers.md`, update all 6 `src/*/README.md` files. | Trademark audit + broken-link audit + UTF-8/LF/BOM check + Format + Build |
| **Wave 6** | [`wave-6-release-gate-artifact-validation-and-dual-review.md`](./wave-6-release-gate-artifact-validation-and-dual-review.md) | Gate + Dual Reviewers (read-only) | Release build + 6-package `.nupkg` audit + 908+ unit tests, Helm/Obs/Aspire/Benchmark validation, trademark/link/LF audit, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` (`PASS`), status closure. | Full Release Gate + Artifact Validation + Dual `PASS` |

### Risk Matrix

| Risk | Mitigation |
| :--- | :--- |
| Invented metric names in Grafana/Prometheus | Cross-checked every PromQL query against the verified 46-instrument inventory in Section 4; automated validation script in Wave 2 & Wave 6 checks every `servicebroker_*` identifier. |
| `ServiceMonitor` 404 because `ServiceBroker.Net.Service` has no `/metrics` | `serviceMonitor.enabled: false` by default; `otel-collector-config.example.yml` + clear README guide; Option B flagged for user sign-off in Section 6. |
| Aspire SQL Server database lacks `ENABLE_BROKER` | `AppHost` attaches `.WithCreationScript(...)` running `ALTER DATABASE [ServiceBroker] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;`. |
| Multi-arch Docker build QEMU/JIT timeouts on `arm64` | `Dockerfile` uses `FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build` so SDK runs natively on `amd64`. |
| Trademark creep in README/Tags/Topics/Helm/Grafana | Automated regex scan in Waves 5 & 6 enforces zero third-party brand names outside `docs/migration-from-amqp-brokers.md`. |
| Secrets or real hostnames in WebUI screenshots | Captured strictly from disposable local SQL container with synthetic demo data (`orders`, `billing`, `shared-errors`, `tmp-cache-sync-*`), metadata-only redaction enabled. |
| Broken Aspire sample polluting main solution build | Standalone `samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx` + isolated `Directory.Build.props`, validated independently in Wave 2 & Wave 6. |

---

## 6. Confirmed Decisions (`Q1` – `Q5`)

1. **Q1 — Option B (Approved):** Add strictly opt-in GA `OpenTelemetry.Extensions.Hosting` + `OpenTelemetry.Exporter.OpenTelemetryProtocol` wiring in `ServiceBroker.Net.Service/Program.cs` (activated only when `OTEL_EXPORTER_OTLP_ENDPOINT` is non-empty; zero overhead/behavior change when unset) during Wave 2 so `.NET Aspire` and OTel Collectors receive live broker traces and metrics out of the box.
2. **Q2 — Approved:** Expand `<PackageTags>` in `Directory.Build.props` with purely technical tags (`sql-server;service-broker;messaging;grpc;pubsub;dlq;outbox;sagas;opentelemetry;microservices;dotnet`).
3. **Q3 — Approved:** Execute the real 1-command benchmark script against local Docker SQL Server 2022 + `ServiceBroker.Net.Service` during Wave 3 and publish real dated measurements + local machine spec in `docs/benchmarks.md` and `README.md`.
4. **Q4 — Approved:** Author `docs/github-metadata-checklist.md` with exact `gh` CLI commands (Topics, About, `service/v6.0.4 --latest`, Discussions) and UI steps (Social Preview `docs/assets/social-preview.png`, Private Vulnerability Reporting) for manual post-merge execution.
5. **Q5 — Approved:** Use workload-free Aspire `17.0.2` NuGet packages (`Aspire.Hosting.AppHost` + `Aspire.Hosting.Dotnet` on standard `Microsoft.NET.Sdk`, replacing the deprecated `Aspire.AppHost.Sdk` / `AddProject<TProject>`) inside standalone `samples/ServiceBroker.Net.Aspire/`.
