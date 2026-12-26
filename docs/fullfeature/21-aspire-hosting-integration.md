# 21 — Official `.NET Aspire` Hosting Integration Package (`ServiceBroker.Net.Aspire.Hosting`) [DONE]

| Field | Value |
| :--- | :--- |
| **Status** | **Done** — Implemented and verified (`docs/fullfeature/21/README.md`). |
| **Priority** | **#21** (`v6.x` Adoption & Ecosystem) |
| **Estimated Adoption Multiplier** | **8.5 / 10** — Turns `.NET Aspire` adoption from 40 lines of sample boilerplate into a 2-line NuGet integration, unlocking first-class discoverability on NuGet.org for modern `.NET 10` greenfield teams. |
| **Relative Effort** | `S` |
| **Target Projects / Packages** | New packable NuGet `src/ServiceBroker.Net.Aspire.Hosting`, `samples/ServiceBroker.Net.Aspire/`, `.github/workflows/publish-aspire-nuget.yml`, `scripts/New-ReleaseTags.ps1`, `scripts/Update-ReleaseReferences.ps1`. |
| **Dependencies** | [`19-github-and-devops-adoption.md`](./19-github-and-devops-adoption.md) (Done — opt-in OTLP in `service/v6.0.5+` and standalone Aspire sample). |
| **Breaking-Change Risk** | None (purely additive new NuGet package; zero Aspire dependencies added to core packages). |

---

## 1. Problem & Ecosystem Adoption Gap

Today, [`samples/ServiceBroker.Net.Aspire/`](../../samples/ServiceBroker.Net.Aspire/) is a copy-paste sample rather than a published `Aspire.Hosting` NuGet package. Every `.NET Aspire` team adopting ServiceBroker.NET must manually copy the `ENABLE_BROKER` SQL creation script, container image coordinates, HTTP (`:5000`) and gRPC (`:5001`) endpoints, `/health/ready` probe, `.WithOtlpExporter()`, and environment variable wiring.

Teams searching NuGet.org for `Aspire.Hosting` messaging packages discover established brokers immediately, while ServiceBroker.NET remains invisible. Shipping a lean, official **`ServiceBroker.Net.Aspire.Hosting`** package lowers local onboarding to two lines and puts ServiceBroker.NET directly into `.NET 10` Aspire search results.

---

## 2. Architecture & Public API Design

### Resource Model (`ServiceBroker.Net.Aspire.Hosting`)
- **`ServiceBrokerResource : ContainerResource, IResourceWithConnectionString, IResourceWithWaitSupport`**:
  - Exposes named endpoints `http` (`:5000`, management WebUI & health) and `grpc` (`:5001`, HTTP/2 data plane).
  - `ConnectionStringExpression` resolves to the `grpc` endpoint URI (`http://{host}:{port}` or `https://...` when TLS is configured).
  - Adds a dashboard URL annotation pointing to the Monitoring WebUI (`http://...`) so developers can open `:5000` in one click from the Aspire Dashboard.

### Fluent AppHost Extensions
```csharp
var sqlDb = builder.AddSqlServer("sql").AddDatabase("ServiceBroker");
var broker = builder.AddServiceBroker("broker", sqlDb)
    .WithManagementReadOnly(false);

builder.AddProject<Projects.OrderWorker>("order-worker")
    .WithReference(broker)
    .WaitFor(broker);
```

- `AddServiceBroker(string name, IResourceBuilder<SqlServerDatabaseResource> database, string? imageTag = null)`:
  - Attaches an idempotent `ENABLE_BROKER` database creation script to `database`.
  - Configures `ghcr.io/monarch73/servicebroker.net:<default-version>` (kept in sync with releases by `Update-ReleaseReferences.ps1`).
  - Wires `ConnectionStrings__ServiceBroker`, `ServiceBroker__ProvisioningMode=AutoCreate`, `OTEL_SERVICE_NAME`, `/health/ready` HTTP check on `:5000`, `.WithOtlpExporter()`, and `.WaitFor(database)`.
- Fluent configuration helpers on `IResourceBuilder<ServiceBrokerResource>`:
  - `WithProvisioningMode(string mode)` (`AutoCreate`, `ValidateOnly`, `None`)
  - `WithApiKeyAuth(IResourceBuilder<ParameterResource> apiKey)`
  - `WithManagementReadOnly(bool enabled = true)`
  - `WithPayloadInspection(bool enabled = true)`
  - `WithImageTag(string tag)` / `WithImageRegistry(string registry)`

### Optional Client Convenience (`ServiceBroker.Net.Client`)
- Keep client integration zero-friction by supporting standard Aspire `ConnectionStrings:<name>` or `ServiceBroker__GrpcAddress` lookup via an optional additive helper without adding any Aspire package dependency to `ServiceBroker.Net.Client`.

### Release & Supply-Chain Integration
- Add `.github/workflows/publish-aspire-nuget.yml` triggered by `aspire/v*` tags (matching existing NuGet Trusted Publishing OIDC, SLSA provenance, and `--latest=false` conventions).
- Wire `aspire/v<Version>` into [`scripts/New-ReleaseTags.ps1`](../../scripts/New-ReleaseTags.ps1) and add the package's default container image tag constant to [`scripts/Update-ReleaseReferences.ps1`](../../scripts/Update-ReleaseReferences.ps1) so every release stays synchronized automatically.

---

## 3. Ordered Implementation Waves

1. **Wave 1 — Core Package & Isolation (`src/ServiceBroker.Net.Aspire.Hosting`):**
   - Create packable `ServiceBroker.Net.Aspire.Hosting.csproj` (`net10.0`, C# `14.0`, `TreatWarningsAsErrors=true`, XML docs, MIT metadata, `PackageTags` including `aspire;hosting;sql-server;service-broker;grpc;messaging`).
   - Implement `ServiceBrokerResource` and fluent `IDistributedApplicationBuilder` / `IResourceBuilder<ServiceBrokerResource>` extensions.
   - Pin patched transitive dependencies against any `NU1903` advisories and verify `ArchitectureGuardTests` confirms zero Aspire leakage into existing core packages.
2. **Wave 2 — Refactor Sample & Live Smoke Verification:**
   - Update [`samples/ServiceBroker.Net.Aspire/`](../../samples/ServiceBroker.Net.Aspire/) to replace manual container boilerplate with `AddServiceBroker(...)`.
   - Run a live local smoke test confirming `ENABLE_BROKER` creation, broker `/health/ready`, `h2c` gRPC proxying between `PublisherApi`/`OrderWorker` and the broker container, and OTLP spans/metrics in the Aspire Dashboard.
3. **Wave 3 — Release Workflow & Automation:**
   - Add `.github/workflows/publish-aspire-nuget.yml` (SHA-pinned actions, `aspire/v*`, `--latest=false`).
   - Register `aspire/v<Version>` in `scripts/New-ReleaseTags.ps1` and default image tag pin in `scripts/Update-ReleaseReferences.ps1` + `Directory.Build.props` (`AspireMinVerVersionOverride`).
4. **Wave 4 — Docs, Badges & Dual Review:**
   - Add `src/ServiceBroker.Net.Aspire.Hosting/README.md` with NuGet-safe absolute GitHub URLs, update root `README.md` with install snippet + NuGet badge, and run full deterministic gate + parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` reviews.

---

## 4. Risks & Guardrails

- **Zero Core Dependency Leakage:** `Abstractions`, `Client`, `Service`, `Sagas`, `Outbox.Abstractions`, `EntityFrameworkCore`, and `Testing` MUST never gain references to `Aspire.*` packages.
- **Transitive Advisory Hygiene (`NU1903`):** Audit `Aspire.Hosting.SqlServer` transitive dependencies during restore and pin patched versions when needed.
- **HTTP/2 (`h2c`) Proxying:** Explicitly validate cleartext HTTP/2 gRPC forwarding through Aspire's DCP reverse proxy during Wave 2 smoke testing so `PublisherApi` and `OrderWorker` connect reliably without manual port overrides.
- **Default Image Tag Drift:** Always keep the default container image tag in sync via `scripts/Update-ReleaseReferences.ps1` instead of hardcoding stale release tags.

---

## 5. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | `DistributedApplicationTestingBuilder` tests verifying `ServiceBrokerResource` endpoints (`http`/`grpc`), `ENABLE_BROKER` SQL creation script attachment, `/health/ready` health check, `OTEL_SERVICE_NAME` / OTLP env vars, `WithApiKeyAuth`, `WithProvisioningMode`, `WithManagementReadOnly`, `WithPayloadInspection`, and `WithImageTag`. |
| **Packaging** | `.nupkg` inspection confirming clean metadata, bundled README, and zero unwanted runtime dependencies on core packages. |
| **Smoke / E2E** | Standalone `samples/ServiceBroker.Net.Aspire/` Release build (`0 Warning(s), 0 Error(s)`) plus live `dotnet run --project AppHost` check verifying `POST /orders` end-to-end delivery and Aspire Dashboard trace correlation. |
