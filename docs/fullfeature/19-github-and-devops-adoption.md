# 19 — GitHub Discoverability, DevOps Adoption & Legal-Safe Positioning [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented and verified (`docs/fullfeature/19/README.md`). |
| **Priority** | **#19** (`v2.2+` Adoption & DevOps) |
| **Estimated Adoption Multiplier** | **8.5 / 10** — Converts passive GitHub visitors and DevOps/SRE evaluators into active adopters by closing discoverability, visual proof, operational artifact, and credibility gaps with zero trademark exposure. |
| **Relative Effort** | `S–M` |
| **Target Projects / Packages** | `README.md`, `docs/`, `deploy/`, `.github/workflows/`, `SECURITY.md`, GitHub repository metadata & releases. |
| **Dependencies** | None (recommended after [`06`](./06-authenticated-management-and-rbac.md), [`08`](./08-selective-dlq-and-error-routing.md), and [`09`](./09-fault-events-and-lifecycle-observers.md) so WebUI screenshots and observability dashboards reflect current capabilities). |
| **Breaking-Change Risk** | None (documentation, CI/CD, deployment artifacts, and repository metadata only — zero library API or wire changes). |

---

## 1. Problem & DevOps Adoption Gap

A live inspection of `https://github.com/Monarch73/ServiceBroker.NET` revealed that while the underlying engineering is mature (`.NET 10`, HTTP/2 gRPC, zero SQL credentials on clients, DBA `ValidateOnly` zero-DDL scripts, RBAC/OIDC WebUI, selective DLQ replay, Outbox/Inbox, `Fault<T>`, OpenTelemetry, and `780+` passing tests), several high-leverage presentation and operational gaps prevent modern DevOps/SRE teams from discovering or trusting the project:

1. **Zero GitHub Topics (`topics: []`):** Searchers looking for a modern `.NET` / SQL Server / gRPC message broker cannot discover the repository.
2. **No Visual Proof of the Built-in WebUI (`:5000`):** All 6 images on the landing page are badges; DevOps teams accustomed to broker management UIs want to see the live SVG topology, queue depths, selective DLQ replay/purge, and RBAC login before evaluating.
3. **Misleading `Latest` Release Signal:** The GitHub sidebar displays `Testing Harness v5.0.1 Latest`, which can make first-time visitors mistake the repository for a test utility rather than a production broker.
4. **Missing Public Trust & CI Signals:** `.github/workflows/` currently holds only `publish-*` workflows — no visible CI workflow/badge proving unit + real SQL Server Testcontainers tests pass on every commit, no `SECURITY.md`, no GitHub Discussions, and no custom 1280×640 Social Preview image.
5. **Reference-Heavy Landing Page (~51 KB):** Deep port, env-var, and API tables dominate `README.md`, while an architectural comparison table, *"When to Choose / When Not to Choose"* guidance, and a neutral migration guide are missing.
6. **Limited Deployment Artifacts (`deploy/`):** Only 3 `docker-compose.*.yml` files exist today — no Helm chart, Kubernetes probes/`NetworkPolicy`/`ServiceMonitor`, Grafana dashboard JSON, Prometheus alert rules, SBOM/Cosign image signing, or `.NET Aspire` sample.
7. **Unpublished / Unbadged Companion Packages:** `ServiceBroker.Net.Outbox.Abstractions` and `ServiceBroker.Net.EntityFrameworkCore` are built and audited locally but not yet published/badged on NuGet.org alongside `Client`, `Abstractions`, and `Testing`.
8. **Missing Reproducible Benchmarks:** DevOps leads want dated, reproducible throughput (`msg/s`), latency (`p50`/`p95`/`p99`), and memory footprint figures before adopting a broker layer.

---

## 2. Trademark, Legal & Clean-Room Positioning Guardrails

*Note: This section documents pragmatic open-source hygiene and is not formal legal advice. Consult an IP attorney before any commercial offering.*

### Do / Don't Matrix

| Area | Don't (Avoid Friction) | Do (Zero-Friction Posture) |
| :--- | :--- | :--- |
| **Brand & Naming** | Do **not** put third-party trademarks (e.g., MassTransit, RabbitMQ) in project/package names, GitHub repository topics, NuGet tags, logos, or badges. | Use purely technical, descriptive tags: `dotnet`, `csharp`, `sql-server`, `service-broker`, `grpc`, `message-broker`, `microservices`, `outbox-pattern`, `opentelemetry`, `event-driven`, `devops`, `mit-license`. |
| **Positioning Copy** | Do **not** market ServiceBroker.NET as a *"clone"*, *"free [Brand]"*, or *"drop-in replacement"*, and do **not** characterize competitors' commercial licensing or pricing terms. | Lead positively with **our own** facts: *"100% MIT-licensed"*, *"zero extra stateful broker cluster"*, *"HTTP/2 gRPC with zero SQL credentials on clients"*, *"DBA `ValidateOnly` zero-DDL mode"*. |
| **Code & Docs** | Do **not** copy source code, XML doc comments, or documentation prose from third-party messaging frameworks. | Maintain 100% original implementation and wording using `ServiceBroker.Net.*` namespaces and types. |
| **Comparisons** | Do **not** attack specific vendors or cite unverified competitor benchmarks. | Frame comparisons architecturally (*"SQL Server Service Broker + gRPC vs. Dedicated AMQP Broker Clusters"*) with honest *"When to Choose / When Not to Choose"* trade-offs. |
| **Migration Guides** | Do **not** imply affiliation, endorsement, or sponsorship by any third-party product. | Keep any factual mapping neutral and include a standard 1-line trademark notice at the bottom of the guide. |
| **Benchmarks** | Do **not** publish cherry-picked numbers against other brokers. | Publish dated, reproducible `ServiceBroker.NET` benchmarks produced by a 1-command `TestBench` script so teams can measure on their own hardware. |

### Standard Trademark Notice (For Migration Guides)
> *RabbitMQ, MassTransit, and SQL Server are trademarks of their respective owners. ServiceBroker.NET is an independent, MIT-licensed open-source project and is not affiliated with, endorsed by, or sponsored by any of them.*

---

## 3. Ordered Implementation Waves

### Wave 1 — GitHub Discoverability, Visual Proof & Trust Signals
- Update GitHub repository **About** description to neutral, trademark-free copy and add purely technical **Topics** (`dotnet`, `csharp`, `sql-server`, `service-broker`, `grpc`, `message-broker`, `microservices`, `outbox-pattern`, `opentelemetry`, `event-driven`, `devops`, `mit-license`).
- Enable **GitHub Discussions** and upload a custom **1280×640 Social Preview** image (brand mark + architecture tagline + `MIT` + `.NET 10`).
- Capture clean dark-mode **WebUI screenshots** (and optional 10-second GIF) via headed Chrome DevTools MCP covering:
  - Overview & live SVG topology diagram (including custom `DeadLetterEndpoint` badge),
  - Selective DLQ filtering, replay, and purge controls,
  - RBAC sign-in / read-only mode.
  Save compressed assets under `docs/assets/` and embed right below the Mermaid architecture diagram in `README.md`.
- Add `.github/workflows/ci.yml` running `dotnet format --verify-no-changes`, `Release` build (`TreatWarningsAsErrors`), unit tests (incl. `ArchitectureGuardTests`), and SQL Server Testcontainers integration tests on push/PR; add the passing CI badge to `README.md`.
- Add root `SECURITY.md` documenting vulnerability reporting, supported versions, and default security posture (auth modes, payload redaction, least-privilege `sb_service_runtime` SQL role).
- Fix the `Latest` release indicator by setting `make_latest: false` (or publishing broker releases as `Latest`) in [`.github/workflows/publish-testing-nuget.yml`](../../.github/workflows/publish-testing-nuget.yml).
- Publish `ServiceBroker.Net.Outbox.Abstractions` and `ServiceBroker.Net.EntityFrameworkCore` to NuGet.org and add their version badges alongside `Client`, `Abstractions`, and `Testing`.

### Wave 2 — Scannable Landing Page, Architectural Comparison & Migration Guide
- Streamline root [`README.md`](../../README.md) into a crisp landing page: hero + badges + 3-line MIT pitch + Mermaid diagram + WebUI screenshots + concise Quickstart + links to deep docs (move bulky env-var, port, and API reference tables into `docs/`).
- Add an **Architectural Comparison Table** (*"SQL Server Service Broker + gRPC (ServiceBroker.NET)"* vs. *"Dedicated AMQP Broker Clusters"*) covering stateful clusters, HA/DR/backups, client SQL credentials, ACLs, DBA zero-DDL provisioning, OpenTelemetry, built-in RBAC WebUI, and license model.
- Add an honest **"When to Choose / When Not to Choose"** section (highlighting sweet spots such as SQL Server-backed business workflows and ACID outbox/consume-and-forward vs. ultra-high-throughput log streaming).
- Add a neutral, factual `docs/migration-from-amqp-brokers.md` mapping common messaging patterns (`IBus`, `IConsumer<T>`, `ConsumerDefinition<T>`, `UseKillSwitch`, `Fault<T>`, `ITestHarness`, EF Core Outbox) to ServiceBroker.NET idioms, including the standard 1-line trademark disclaimer.

### Wave 3 — Production DevOps Pack (`deploy/`)
- **Kubernetes Helm Chart (`deploy/helm/servicebroker/`):** `Deployment`, separate gRPC (`:5001`) and Management (`:5000`) `Service`s, `/health/live` & `/health/ready` probes, `PodDisruptionBudget`, `HPA`, `NetworkPolicy` (isolating `:5000` from app namespaces), non-root `securityContext`, and optional Prometheus Operator `ServiceMonitor`.
- **Observability Pack (`deploy/observability/`):** Pre-built Grafana dashboard JSON + Prometheus alert rules wired directly to existing `servicebroker.*` OpenTelemetry metrics (DLQ depth/growth, `PoisonMessageQuarantined`, auth denials, receive latency p95/p99, `servicebroker.faults.published`, `servicebroker.observers.errors`).
- **Container Supply-Chain Hardening:** Update [`.github/workflows/publish-service-docker.yml`](../../.github/workflows/publish-service-docker.yml) for multi-arch (`linux/amd64`, `linux/arm64`) non-root images on GHCR with explicit semver tags, SBOM generation, and Cosign keyless signing; add a GHCR image badge to `README.md`.
- **`.NET Aspire` Sample:** Add a minimal, self-contained Aspire AppHost example wiring SQL Server, `ghcr.io/monarch73/servicebroker.net`, a publisher/consumer pair, and the Aspire OTel dashboard.

### Wave 4 — Reproducible Benchmarks & Verification
- Add a deterministic, 1-command benchmark mode/script powered by `ServiceBroker.Net.TestBench` capturing throughput (`msg/s`), latency (`p50`/`p95`/`p99`), and steady-state `ServiceBroker.Net.Service` memory footprint (single-node and multi-replica).
- Record dated, reproducible benchmark results + hardware/SQL Server spec in `README.md` (linking to full methodology under `docs/`).
- Run a final trademark, broken-link, image-size, and UTF-8/LF hygiene audit across all modified and newly created files.

---

## 4. Risks & Guardrails

- **Trademark Drift in Future Edits:** Re-check `README.md`, `src/*/README.md`, `.csproj` `<PackageTags>`, and GitHub Topics before every major release to ensure zero third-party brand names creep into SEO tags, badges, or package metadata.
- **Unreproducible or Stale Benchmarks:** Always include hardware specs, SQL Server edition, payload size, concurrency, and date alongside every benchmark number, and only publish measurements from ServiceBroker.NET itself.
- **WebUI Screenshot Secrets:** Capture screenshots strictly from disposable local Testcontainers instances using synthetic demo data (`orders`, `billing`, `shared-errors`) — never real hostnames, API keys, or tokens.
- **Helm / Docker Drift:** Validate the Helm chart with `helm lint` / `helm template` and verify CI workflows on a real push before announcing.
- **Cross-Platform Hygiene:** Pure UTF-8 without BOM, LF (`\n`) line endings, single trailing LF, and zero broken relative links across all Markdown and YAML docs.

---

## 5. Verification & Audit Checklist

| Area | Check |
| :--- | :--- |
| **Legal / Trademark Hygiene** | Zero third-party trademarks in repo Topics, NuGet `<PackageTags>`, badges, logos, or hero copy; standard 1-line disclaimer present on migration guide; zero copied third-party code/prose. |
| **GitHub Signals** | Technical Topics set, About box neutralized, `Latest` release points to broker (not `Testing Harness`), `.github/workflows/ci.yml` green with badge, `SECURITY.md` live, Discussions enabled, Social Preview uploaded. |
| **Visuals & README** | Compressed dark-mode WebUI screenshots render cleanly on GitHub (light & dark themes), architectural comparison table + *"When to Choose"* live, zero broken relative links. |
| **DevOps Artifacts** | `helm lint` + `helm template` pass; Grafana JSON imports cleanly and references exact implemented `servicebroker.*` metric names; multi-arch GHCR image pulls on `amd64` and `arm64`. |
| **Benchmarks** | 1-command `TestBench` benchmark script runs cleanly and reproduces the published dated metrics table. |
