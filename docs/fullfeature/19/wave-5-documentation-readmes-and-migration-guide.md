# Wave 5 — Scannable Landing Page, Extracted Docs, Package READMEs & Neutral Migration Guide

## Goal
Transform root `README.md` into a concise, high-conversion DevOps & developer landing page with visual proof, architectural comparison, honest *"When to Choose / When Not to Choose"* guidance, and dated benchmarks; extract bulky reference material cleanly into `docs/`; add a neutral, trademark-safe migration guide; and remove all stale "Upcoming NuGet" banners across all 6 `src/*/README.md` files.

## Files to Create / Modify
1. **Create `docs/configuration-and-security-reference.md`:**
   - Extract verbatim (zero data loss) from current `README.md`: dual-port isolation table (`:5000`/`:5001`), complete `ServiceBroker.Net.Service` env-var table, Management API endpoint summary, Selective DLQ & custom `DeadLetterEndpoint` JSON + curl examples, Management API Auth & RBAC matrix, and gRPC Data Plane Security & ACL examples.
2. **Create `docs/developer-guide.md`:**
   - Extract verbatim (zero data loss) from current `README.md`: full Namespace Quick Reference across all 6 NuGet packages, complete Publisher/Consumer/Batch/Temporary Endpoint/Scheduling/Fault<T>/Observers/Outbox/Sagas/Testing walkthroughs, and TestBench MCP + Claude CLI quickstart.
3. **Create `docs/migration-from-amqp-brokers.md`:**
   - Neutral, factual architecture & pattern mapping guide for `.NET` teams moving from dedicated AMQP brokers or enterprise `.NET` messaging stacks to ServiceBroker.NET:
     - Concept mapping table (`IBus`, `IPublishEndpoint`, `ISendEndpointProvider`, `IConsumer<T>`, `IConsumer<Batch<T>>`, `ConsumerDefinition<T>`, `UseImmediateRetry` / `UseDelayedRedelivery`, `UseKillSwitch` / `UseCircuitBreaker` / `UseRateLimit`, `Fault<T>`, `IMessageScheduler`, `ServiceBrokerStateMachine<TState>`, `AddEntityFrameworkOutbox` / `UseEntityFrameworkInbox`, `ITestHarness`, `TemporaryEndpoint`).
     - Key operational differences (SQL Server Service Broker queues vs AMQP exchanges/bindings, URN `[MessageType]` vs CLR type names, broker-held transactional `RECEIVE` & atomic consume-and-forward, `ValidateOnly` DBA scripts).
     - Mandatory standard 1-line trademark notice at the bottom:
       > *RabbitMQ, MassTransit, and SQL Server are trademarks of their respective owners. ServiceBroker.NET is an independent, MIT-licensed open-source project and is not affiliated with, endorsed by, or sponsored by any of them.*
4. **Streamline Root `README.md` (~250–320 lines):**
   - **Hero & Badges:** `CI` (`ci.yml`), `GHCR` Docker image (`ghcr.io/monarch73/servicebroker.net`), all **6** live NuGet badges (`Client`, `Abstractions`, `Testing`, `Sagas`, `Outbox.Abstractions`, `EntityFrameworkCore`), `.NET 10`, `MIT License`, and SQL Server platforms (`2019 | 2022 | 2025 | Azure SQL MI`).
   - **3-Line MIT-First Pitch:** Zero third-party trademarks; highlight 100% MIT license, zero extra stateful broker cluster, HTTP/2 gRPC with zero SQL credentials on clients, and DBA `ValidateOnly` zero-DDL mode.
   - **Architecture Diagram:** Existing Mermaid Client–Server flowchart.
   - **Built-In Monitoring & Operations WebUI (`:5000`):** Embed the 3 dark-mode screenshots from `docs/assets/` (`webui-overview-topology.png`, `webui-dlq-selective.png`, `webui-rbac-auth.png`) with crisp alt-text and captions.
   - **Architectural Comparison Table:** *"SQL Server Service Broker + gRPC (ServiceBroker.NET)"* vs *"Dedicated AMQP Broker Clusters"* covering stateful broker cluster footprint, HA/DR/backups, client SQL credentials, per-endpoint ACLs, DBA zero-DDL provisioning, OpenTelemetry, built-in RBAC WebUI, and licensing (strictly neutral, zero vendor attacks or trademarks).
   - **Honest "When to Choose / When Not to Choose" Section:**
     - *Choose ServiceBroker.NET when:* already running SQL Server 2019+/Azure SQL MI, need ACID transactional messaging/outbox/sagas without operating a second stateful broker cluster, need strict client SQL isolation & DBA zero-DDL rollouts.
     - *Do NOT choose ServiceBroker.NET when:* you need ultra-high-throughput partitioned event-log streaming (`100k+ msg/s` replayable log retention), non-SQL-Server-only shops, Azure SQL Single DB (`EngineEdition=5`), or native AMQP/MQTT/STOMP wire protocol interoperability.
   - **Concise Quickstart:** 1-command `docker compose -f deploy/docker-compose.quickstart.yml up -d` OR `docker run ghcr.io/monarch73/servicebroker.net:latest`, concise `dotnet add package` block listing all 6 live NuGet packages, and a tight 25-line Publisher + Consumer snippet.
   - **Reproducible Benchmarks Summary:** Dated results table copied from `docs/benchmarks.md` with hardware/SQL spec and 1-command link to `benchmarks/` + `docs/benchmarks.md`.
   - **Production DevOps & Documentation Hub:** Curated links to `deploy/helm/servicebroker/`, `deploy/observability/`, `samples/ServiceBroker.Net.Aspire/`, `SECURITY.md`, `docs/configuration-and-security-reference.md`, `docs/developer-guide.md`, `docs/operations-runbook.md`, `docs/migration-from-amqp-brokers.md`, `docs/benchmarks.md`, `docs/spec/README.md`, and all 6 package READMEs.
5. **Update All 6 `src/*/README.md` Files:**
   - `src/ServiceBroker.Net.Outbox.Abstractions/README.md`: Remove `Upcoming NuGet package` banner & `<ProjectReference>` snippet; show `dotnet add package ServiceBroker.Net.Outbox.Abstractions`.
   - `src/ServiceBroker.Net.Sagas/README.md`: Remove `Upcoming NuGet package` banner & `<ProjectReference>` snippet; show `dotnet add package ServiceBroker.Net.Sagas`.
   - `src/ServiceBroker.Net.EntityFrameworkCore/README.md`: Remove `Upcoming NuGet package` banner & `<ProjectReference>` snippet; show `dotnet add package ServiceBroker.Net.EntityFrameworkCore`; update bottom `Sagas` link to NuGet.org.
   - `src/ServiceBroker.Net.Abstractions/README.md`: Remove `(upcoming NuGet)` labels from bottom links and link all companion packages to NuGet.org.
   - `src/ServiceBroker.Net.Testing/README.md`: Remove `(upcoming NuGet)` labels from bottom links and link all companion packages to NuGet.org.
   - `src/ServiceBroker.Net.Client/README.md`: Verify zero stale "upcoming" labels, zero broken links, and zero third-party trademarks.

## Verification Gate
1. **Trademark Audit:** Automated scan across all created/modified files + `README.md`, `src/*/README.md`, `Directory.Build.props`, `src/*/*.csproj`, `deploy/`, `samples/`, `benchmarks/`, `.github/`, `SECURITY.md` confirms `0` third-party trademarks outside `docs/migration-from-amqp-brokers.md`, and confirms the mandatory 1-line disclaimer is present in `docs/migration-from-amqp-brokers.md`.
2. **Broken Relative Link Audit:** Automated link checker verifies every relative Markdown link and image path resolves to an existing file on disk.
3. **Encoding & Line-Ending Audit:** Pure UTF-8 (no BOM), LF (`\n`, zero CRLF), single trailing LF across all modified/created files.
4. `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore` and `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore`.
