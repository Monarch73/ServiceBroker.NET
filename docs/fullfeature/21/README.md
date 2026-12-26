# Feature 21 Specification & Execution Plan: Official `.NET Aspire` Hosting Integration (`ServiceBroker.Net.Aspire.Hosting`)

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/21-aspire-hosting-integration.md`](../21-aspire-hosting-integration.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Breaking-Change Risk:** **None** — purely additive new NuGet package (`ServiceBroker.Net.Aspire.Hosting`) plus one additive zero-Aspire configuration convenience extension on `ServiceBroker.Net.Client`. Zero changes to `protos/servicebroker/v1/broker.proto`, `[sb]` SQL schema (`CurrentSchemaVersion = 3`), or existing public signatures.
- **Legal / Trademark Safety:** Zero third-party broker or framework trademarks in package IDs, `<PackageTags>`, XML docs, C# identifiers, workflows, or READMEs.
- **Line Endings & Style:** UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, full XML docs on all `public` APIs.

---

## 1. Goal & Scope

Ship an official, lean, workload-free **`.NET Aspire 17.0.2`** hosting integration package — **`ServiceBroker.Net.Aspire.Hosting`** — that collapses ~30 lines of manual SQL Server `ENABLE_BROKER`, container endpoint, health check, and OTLP boilerplate into a 2-line AppHost registration (`builder.AddServiceBroker("servicebroker", sqlDb)` + `.WithReference(broker)`), backed by full release automation (`aspire/v*`), zero core dependency leakage, and live smoke-tested HTTP/2 (`h2c`) gRPC proxying.

### In Scope
- **Wave 1 — Core Hosting Package, Client Convenience Helper & Isolated Unit Tests:**
  - New packable library `src/ServiceBroker.Net.Aspire.Hosting/` referencing `Aspire.Hosting 17.0.2` and `Aspire.Hosting.SqlServer 17.0.2` (plus `Microsoft.Bcl.Cryptography 10.0.16` and `YamlDotNet 18.1.2` transitive `NU1903` pins via `Directory.Packages.props`).
  - Public resource model (`ServiceBrokerResource`, `ServiceBrokerContainerImageTags`, `ServiceBrokerProvisioningMode`) and fluent hosting extensions (`AddServiceBroker`, `WithProvisioningMode`, `WithApiKeyAuth`, `WithApiKeyHash`, `WithManagementReadOnly`, `WithPayloadInspection`).
  - Zero-Aspire additive client convenience extension `ServiceBrokerClientOptionsConfigurationExtensions.UseServiceAddressFromConfiguration(...)` in `src/ServiceBroker.Net.Client/` supporting Aspire `ConnectionStrings:<name>` and `ServiceBroker:GrpcAddress` / `ServiceBroker:ServiceAddress`.
  - Dedicated fast unit test project `src/ServiceBroker.Net.Aspire.Hosting.Tests/` (zero Docker) + `ArchitectureGuardTests` zero-Aspire-leakage guards in `ServiceBroker.Net.Tests` + `.github/workflows/ci.yml` unit test step.
- **Wave 2 — Sample Refactor & Live Smoke Verification:**
  - Refactor `samples/ServiceBroker.Net.Aspire/` (`AppHost`, `PublisherApi`, `OrderWorker`) to use `builder.AddServiceBroker("servicebroker", sqlDb)` and `.WithReference(broker)`.
  - Verify Release build (`0 Warning(s), 0 Error(s)`) and run a live local Aspire + Docker smoke test verifying `ENABLE_BROKER` creation, `/health/ready`, cleartext HTTP/2 (`h2c`) gRPC delivery (`POST /orders` -> `OrderSubmittedConsumer`), Monitoring WebUI dashboard link, and OTLP telemetry.
- **Wave 3 — Release Workflow & Script Automation:**
  - Add `.github/workflows/publish-aspire-nuget.yml` (`aspire/v*`, SHA-pinned actions, NuGet Trusted Publishing OIDC, SLSA provenance attestation, `--latest=false`, `.nupkg`/`.nuspec` boundary checks, zero smoke-test bloat).
  - Add `AspireMinVerVersionOverride` to `Directory.Build.props`, register `aspire/v<Version>` in `scripts/New-ReleaseTags.ps1` (Tier 2), and update `scripts/Update-ReleaseReferences.ps1` to keep `ServiceBrokerContainerImageTags.DefaultTag` synchronized automatically.
- **Wave 4 — Dedicated Documentation, Package READMEs & Badges:**
  - Author NuGet-ready `src/ServiceBroker.Net.Aspire.Hosting/README.md` (absolute GitHub URLs, quickstart, API reference, security guide).
  - Update `samples/ServiceBroker.Net.Aspire/README.md`, root `README.md` (add NuGet badge, install snippet, 7-package inventory), and `docs/developer-guide.md`.
- **Wave 5 — Release Gate, 7-Package Audit & Parallel Dual Review:**
  - Full `.NET 10` Release gate, all 7 packable `.nupkg` boundary inspections, Aspire sample build, PowerShell/YAML validation, trademark/link/LF hygiene audit, parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and status closure.

### Out of Scope
- Adding any `Aspire.*` reference to `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, `ServiceBroker.Net.Sagas`, `ServiceBroker.Net.Outbox.Abstractions`, `ServiceBroker.Net.EntityFrameworkCore`, `ServiceBroker.Net.Testing`, `ServiceBroker.Net.TestBench`, or `ServiceBroker.Net.Tests`.
- Creating a separate `ServiceBroker.Net.Aspire.Client` NuGet package (zero-Aspire `UseServiceAddressFromConfiguration` on `ServiceBroker.Net.Client` achieves identical ergonomics with zero extra package sprawl).
- Configuring TLS/mTLS server certificates or Management OIDC/JWT/ForwardedHeaders through Aspire hosting helpers (callers can compose standard `.WithEnvironment(...)` and `.WithBindMount(...)` on `IResourceBuilder<ServiceBrokerResource>`).
- Publishing `aspire/v*` to NuGet.org during implementation waves (performed manually via `scripts/New-ReleaseTags.ps1` post-merge).

---

## 2. Acceptance Criteria (`AC-1` – `AC-16`)

1. **AC-1 (Packable Hosting Integration Project):** `src/ServiceBroker.Net.Aspire.Hosting/ServiceBroker.Net.Aspire.Hosting.csproj` targets `net10.0` / C# `14.0`, enables `IsPackable=true`, `EnablePackageValidation=true`, `GenerateDocumentationFile=true`, `TreatWarningsAsErrors=true`, `MinVerTagPrefix=aspire/v`, MIT license metadata, bundled `README.md`, trademark-free `<PackageTags>` including `aspire;hosting;sql-server;service-broker;grpc;messaging`, references `Aspire.Hosting 17.0.2` and `Aspire.Hosting.SqlServer 17.0.2` (NEVER `Aspire.Hosting.AppHost`), and restores with zero `NU1903` advisories.
2. **AC-2 (`ServiceBrokerResource` Model & Endpoints):** `ServiceBrokerResource` inherits `ContainerResource` and implements `IResourceWithConnectionString` and `IResourceWithWaitSupport`; exposes named endpoints `http` (target port `5000`) and `grpc` (target port `5001`) via `HttpEndpoint` and `GrpcEndpoint`; resolves `ConnectionStringExpression` to the `grpc` endpoint URL (`{scheme}://{host}:{port}`); and annotates the Aspire Dashboard with a friendly `"Monitoring WebUI"` URL for `http` (with `grpc` marked `DetailsOnly`).
3. **AC-3 (`AddServiceBroker` Wiring & `ENABLE_BROKER` Script Safety):** `AddServiceBroker(name, database, imageTag?, httpPort?, grpcPort?, configureEnableBrokerScript = true)`:
   - Reads `database.Resource.DatabaseName` (never hardcodes `"ServiceBroker"`), safely escapes SQL string literals (`'` -> `''`) and bracketed identifiers (`]` -> `]]`), and when `configureEnableBrokerScript` is `true` (default) attaches an idempotent single-batch `ENABLE_BROKER` creation script via public `database.WithCreationScript(...)` with zero reflection against internal Aspire annotations. Callers providing a custom creation script can pass `configureEnableBrokerScript: false` to keep their script untouched.
   - Configures image coordinates via `ServiceBrokerContainerImageTags` (`Registry = "ghcr.io"`, `Image = "monarch73/servicebroker.net"`, `DefaultTag = "6.0.5"`), splitting registry from image path so `.WithImageRegistry(...)` and `.WithImageTag(...)` work cleanly.
   - Wires `ConnectionStrings__ServiceBroker`, `ServiceBroker__ProvisioningMode=AutoCreate`, `OTEL_SERVICE_NAME=<name>`, HTTP readiness health check `/health/ready` on `http`, `.WithOtlpExporter()`, and `.WaitFor(database)`.
4. **AC-4 (Fluent Configuration Extensions):**
   - `WithProvisioningMode(ServiceBrokerProvisioningMode)` and `WithProvisioningMode(string)` validate allowed values (`AutoCreate`, `ValidateOnly`, `None`) fail-fast and set `ServiceBroker__ProvisioningMode`.
   - `WithManagementReadOnly(bool enabled = true)` sets `ServiceBroker__Management__ReadOnlyMode` (`"true"` / `"false"`).
   - `WithPayloadInspection(bool enabled = true)` sets `ServiceBroker__Management__EnablePayloadInspection` (`"true"` / `"false"`).
   - `WithApiKeyAuth(IResourceBuilder<ParameterResource> apiKey, string principal = "aspire-client", bool allowAllOperations = true)` enables `ServiceBroker__Security__Grpc__Mode=ApiKey`, computes the 64-char lowercase SHA-256 hex digest in Run mode (zero plaintext in container env vars; zeroing temporary UTF-8 byte buffers), supports multiple calls with monotonic indices (`ApiKeys__0__*`, `ApiKeys__1__*`), optionally attaches wildcard ACLs for `principal`, and throws a clear `InvalidOperationException` in Publish mode directing callers to `WithApiKeyHash(...)`.
   - `WithApiKeyHash(IResourceBuilder<ParameterResource> keySha256, string principal = "aspire-client", bool allowAllOperations = true)` binds pre-hashed SHA-256 digests directly in both Run and Publish modes (validating 64-char hex in Run mode).
   - Native Aspire `ContainerResourceBuilderExtensions.WithImageTag` and `WithImageRegistry` work directly on `IResourceBuilder<ServiceBrokerResource>` with zero shadowing or ambiguity.
5. **AC-5 (Zero-Aspire Client Convenience Helper):** `ServiceBroker.Net.Client` adds `ServiceBrokerClientOptionsConfigurationExtensions.UseServiceAddressFromConfiguration(this ServiceBrokerClientOptions options, IConfiguration configuration, string connectionName = "servicebroker")` resolving `ConnectionStrings:{connectionName}` -> `ServiceBroker:GrpcAddress` -> `ServiceBroker:ServiceAddress`, failing fast with `ServiceBrokerConfigurationException` on malformed or non-HTTP(S) URIs (never echoing raw values), preserving default `ServiceAddress` when unset, with zero Aspire dependencies and full unit test coverage in `ServiceBroker.Net.Tests`.
6. **AC-6 (Strict Core Dependency Isolation):** `ArchitectureGuardTests` verifies zero `Aspire.*` or `ServiceBroker.Net.Aspire.*` references in all 8 existing projects (`Abstractions`, `Client`, `Service`, `Sagas`, `Outbox.Abstractions`, `EntityFrameworkCore`, `Testing`, `TestBench`) and verifies `ServiceBroker.Net.Aspire.Hosting.csproj` has zero references to `Aspire.Hosting.AppHost`, `ServiceBroker.Net.*`, `Microsoft.Data.SqlClient`, `Grpc.*`, or `EntityFrameworkCore`. `ServiceBroker.Net.Tests` remains free of `Aspire.*` references.
7. **AC-7 (Dedicated Fast Unit Test Suite & CI Coverage):** `src/ServiceBroker.Net.Aspire.Hosting.Tests/` tests all public APIs, defaults, escaping, custom script preservation, SHA-256 hashing, Publish-mode guard, multi-key indexing, invalid arguments, and `WithImageTag`/`WithImageRegistry` in-memory without Docker (`[TestCategory("Unit")]`). `.github/workflows/ci.yml` executes both `ServiceBroker.Net.Tests` and `ServiceBroker.Net.Aspire.Hosting.Tests` on every push/PR.
8. **AC-8 (Refactored Aspire Sample):** `samples/ServiceBroker.Net.Aspire/` replaces manual SQL creation script and container wiring in `AppHost/Program.cs` with `builder.AddServiceBroker("servicebroker", sqlDb)` and wires `PublisherApi`/`OrderWorker` via `.WithReference(broker).WaitFor(broker)`, building cleanly in `Release` (`0 Warning(s), 0 Error(s)`).
9. **AC-9 (Live Local Smoke Verification):** Running `samples/ServiceBroker.Net.Aspire/AppHost` locally against Docker confirms SQL Server `ENABLE_BROKER` initialization, broker `/health/ready` (`200 OK`), cleartext HTTP/2 (`h2c`) gRPC proxying through Aspire DCP (`POST /orders` returns `202 Accepted` and `OrderSubmittedConsumer` logs processed delivery), and OTLP telemetry ingestion.
10. **AC-10 (NuGet Release Workflow Parity):** `.github/workflows/publish-aspire-nuget.yml` triggers on `aspire/v*` and `workflow_dispatch` (`dry_run`, `version_override`), uses SHA-pinned actions matching existing workflows, authenticates via NuGet Trusted Publishing OIDC, emits SLSA provenance attestation, passes `--latest=false` on non-prerelease GitHub Releases, validates `.nupkg`/`.snupkg`/README/XML docs/required & forbidden `.nuspec` dependencies, and contains zero smoke-test bloat.
11. **AC-11 (Release Script & Version Synchronization):** `Directory.Build.props` adds `AspireMinVerVersionOverride`; `scripts/New-ReleaseTags.ps1` registers `aspire/v<Version>` in Tier 2 (`publish-aspire-nuget.yml`); `scripts/Update-ReleaseReferences.ps1` updates `ServiceBrokerContainerImageTags.DefaultTag` (replacing the removed `AppHost/Program.cs` `.AddContainer(...)` rule) and passes `-WhatIf` cleanly.
12. **AC-12 (NuGet-Ready Package README):** `src/ServiceBroker.Net.Aspire.Hosting/README.md` uses NuGet-safe absolute GitHub URLs, documents installation, 2-line AppHost quickstart, client wiring (`WithReference` + `UseServiceAddressFromConfiguration`), full fluent API table, `WithApiKeyAuth` vs `WithApiKeyHash`, and zero third-party trademarks.
13. **AC-13 (Repository Documentation & Badges):** Root `README.md` adds the `NuGet Aspire.Hosting` badge, `dotnet add package ServiceBroker.Net.Aspire.Hosting` install line, updates package count (`6` -> `7`) and NuGet README footer links; `samples/ServiceBroker.Net.Aspire/README.md` and `docs/developer-guide.md` are updated consistently.
14. **AC-14 (Strict Legal / Trademark & Link Hygiene):** Automated audit confirms zero third-party broker/framework trademarks across all created/modified files, zero broken relative Markdown links, pure UTF-8 without BOM, LF (`\n`, zero CRLF), and single trailing LF.
15. **AC-15 (Full Release Gate & 7-Package `.nupkg` Audit):** `dotnet format --verify-no-changes`, `Release` build (`0 Warning(s), 0 Error(s)`), all 7 packable `.nupkg` inspections, `ServiceBroker.Net.Tests` (`Unit`), `ServiceBroker.Net.Aspire.Hosting.Tests` (`Unit`), and standalone `samples/ServiceBroker.Net.Aspire` Release build all pass.
16. **AC-16 (Parallel Dual Review & Status Closure):** Parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major); `docs/fullfeature/21/README.md`, `docs/fullfeature/21-aspire-hosting-integration.md`, and `docs/fullfeature/README.md` are marked Done.

---

## 3. Architectural Decisions & Trade-Offs (`D1` – `D9`)

### D1. Solution Membership & Dedicated Test Project (`src/ServiceBroker.Net.Aspire.Hosting.Tests`)
- **Decision:** Add `src/ServiceBroker.Net.Aspire.Hosting` and `src/ServiceBroker.Net.Aspire.Hosting.Tests` to root `ServiceBroker.Net.slnx` and manage Aspire/transitives centrally in root `Directory.Packages.props`. Keep `ServiceBroker.Net.Tests` **100% free** of `Aspire.*` packages.
- **Pros:**
  - `dotnet format`, `dotnet build`, `ArchitectureGuardTests` (`RCS1060` + file-scoped namespace scans across `src/`), and `.github/workflows/ci.yml` protect the Aspire hosting package automatically on every PR.
  - Because `CentralPackageTransitivePinningEnabled=true` pins `Microsoft.Bcl.Cryptography 10.0.16` (already present) and `YamlDotNet 18.1.2` only when present in a project's dependency graph, existing core libraries incur **zero** transitive package changes while `ServiceBroker.Net.Aspire.Hosting.nuspec` inherits the `NU1903`-safe minimum version pins automatically for downstream AppHosts.
  - Isolating Aspire tests in `ServiceBroker.Net.Aspire.Hosting.Tests` keeps `ServiceBroker.Net.Tests` lean and avoids coupling core unit/integration test compilation to `Aspire.Hosting`.
- **Cons (Mitigated):**
  - Root `dotnet restore` downloads `Aspire.Hosting` and `Aspire.Hosting.SqlServer` (~3 MB NuGet metadata/assemblies, zero DCP executable since `Aspire.Hosting.AppHost` is NOT referenced).
  - `.editorconfig` adds `[src/ServiceBroker.Net.Aspire.Hosting.Tests/**/*.cs]` (`CA1707 = none`) matching `ServiceBroker.Net.Tests`, and `.github/workflows/ci.yml` adds one 3-second `dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests` step.

### D2. Official Aspire Namespace Convention (`<RootNamespace>Aspire.Hosting</RootNamespace>`)
- **Decision (Pending Q1 sign-off):** Set `<RootNamespace>Aspire.Hosting</RootNamespace>` on `ServiceBroker.Net.Aspire.Hosting.csproj`:
  - `ServiceBrokerResourceBuilderExtensions` -> `namespace Aspire.Hosting;` (root folder)
  - `ServiceBrokerResource`, `ServiceBrokerContainerImageTags`, `ServiceBrokerProvisioningMode` -> `namespace Aspire.Hosting.ApplicationModel;` (`ApplicationModel/` folder)
  - Internal helpers (`ServiceBrokerDatabaseScriptBuilder`, `ServiceBrokerApiKeyConfigurationState`, `ServiceBrokerApiKeyHasher`) -> `namespace Aspire.Hosting.Internal;` (`Internal/` folder)
- **Rationale:** Matches Microsoft's official Aspire hosting integration guidelines, passes `IDE0130` (`dotnet_style_namespace_match_folder = true`) and `RCS1060` with zero suppressions, and makes `builder.AddServiceBroker(...)` discoverable in AppHost `Program.cs` with zero extra `using` directives.

### D3. Reuse Native `ContainerResourceBuilderExtensions.WithImageTag` / `WithImageRegistry`
- **Decision:** Split image coordinates into `ServiceBrokerContainerImageTags.Registry` (`"ghcr.io"`), `Image` (`"monarch73/servicebroker.net"`), and `DefaultTag` (`"6.0.5"`), applied via `.WithImage(Image, tag).WithImageRegistry(Registry)`. Do **not** declare duplicate `WithImageTag`/`WithImageRegistry` extensions on `IResourceBuilder<ServiceBrokerResource>`.
- **Rationale:** `ServiceBrokerResource` inherits `ContainerResource`, so Aspire's built-in `WithImageTag<T>` and `WithImageRegistry<T>` already work seamlessly without shadowing or overload ambiguity, and splitting `Registry` from `Image` ensures `.WithImageRegistry("private.registry.io")` swaps only the host instead of prepending it before `ghcr.io/`.

### D4. Dynamic Host Ports by Default (`httpPort = null`, `grpcPort = null`)
- **Decision:** `AddServiceBroker` exposes optional `int? httpPort = null, int? grpcPort = null` (both defaulting to `null` for DCP-allocated ephemeral ports, targeting container ports `5000` and `5001`).
- **Rationale:** Prevents port-`5000`/`5001` collisions when running multiple Aspire apps or local Docker stacks simultaneously, matching official Aspire SQL Server/Redis hosting conventions, while allowing explicit fixed ports when desired.

### D5. SQL Server `ENABLE_BROKER` Script Escaping & Opt-Out (`configureEnableBrokerScript`)
- **Decision:** Derive the target database name exclusively from `database.Resource.DatabaseName` (validated non-empty and `<= 128` characters). Escape `'` -> `''` in `N'...'` literals and `]` -> `]]` in `[...]` identifiers. Because `Aspire.Hosting.SqlServer 17.0.2` does not expose a public reader for the database creation script (`SqlServerCreateDatabaseScriptAnnotation` is `internal`), `AddServiceBroker` accepts `bool configureEnableBrokerScript = true`: when `true`, it attaches the idempotent single-batch `CREATE DATABASE` + `ENABLE_BROKER` script via public `database.WithCreationScript(...)` (no `GO` batch separator, zero reflection); callers supplying their own custom creation script pass `configureEnableBrokerScript: false` to leave it untouched.

### D6. Secure SHA-256 API Key Wiring (`WithApiKeyAuth` + `WithApiKeyHash`)
- **Decision (Pending Q3 sign-off):** Because `ServiceBroker.Net.Service` enforces SHA-256 hashed keys (`ServiceBroker:Security:Grpc:ApiKeys[i]:KeySha256`) and deny-by-default ACLs (`Policies`), `WithApiKeyAuth(apiKey, principal, allowAllOperations)` computes the lowercase 64-char SHA-256 hex digest in memory during Aspire Run mode (zeroing UTF-8 key bytes via `CryptographicOperations.ZeroMemory`, never passing plaintext to the broker container), indexes multiple credentials sequentially via internal `ServiceBrokerApiKeyConfigurationState` annotation, optionally grants wildcard ACLs for `principal`, and throws a clear `InvalidOperationException` in Publish mode directing production manifests to `WithApiKeyHash(keySha256, principal, allowAllOperations)`.

### D7. Zero-Aspire Client Convenience Helper (`ServiceBroker.Net.Client`)
- **Decision:** Add `ServiceBrokerClientOptionsConfigurationExtensions.UseServiceAddressFromConfiguration(IConfiguration, string connectionName = "servicebroker")` directly in `ServiceBroker.Net.Client` (referencing `Microsoft.Extensions.Configuration.Abstractions 10.0.16`, already transitively present via `Microsoft.Extensions.Hosting.Abstractions`), resolving `ConnectionStrings:{connectionName}` -> `ServiceBroker:GrpcAddress` -> `ServiceBroker:ServiceAddress`.
- **Rationale:** Gives Aspire `.WithReference(broker)` consumers a 1-line client setup without creating a separate client integration package or adding any Aspire dependency to `ServiceBroker.Net.Client`.

### D8. Release Tiering (`aspire/v*` in Tier 2) & Automated `DefaultTag` Sync
- **Decision:** Place `aspire/v<Version>` (`publish-aspire-nuget.yml`) in **Tier 2** of `scripts/New-ReleaseTags.ps1` (after Tier 1 `service/v<Version>` pushes the matching GHCR container image, and parallel with `sagas/v*` and `outbox/v*`). Update `scripts/Update-ReleaseReferences.ps1` to synchronize `ServiceBrokerContainerImageTags.DefaultTag` automatically on every release.

### D9. Sample Reference Strategy (`samples/ServiceBroker.Net.Aspire/AppHost`)
- **Decision (Pending Q4 sign-off):** Reference `..\..\..\src\ServiceBroker.Net.Aspire.Hosting\ServiceBroker.Net.Aspire.Hosting.csproj` via `<ProjectReference>` in `samples/ServiceBroker.Net.Aspire/AppHost` so local builds, Wave 2 live smoke testing, and `Update-ReleaseReferences.ps1 -VerifyAspireBuild` work cleanly before and after NuGet publication. Keep `PublisherApi` and `OrderWorker` on published `ServiceBroker.Net.Client 6.0.5` using `builder.Configuration.GetConnectionString("servicebroker")`.

---

## 4. Public API Surface

### 4.1 `ServiceBroker.Net.Aspire.Hosting`

```csharp
namespace Aspire.Hosting.ApplicationModel;

/// <summary>Default container image coordinates for ServiceBroker.Net.Service.</summary>
public static class ServiceBrokerContainerImageTags
{
    public const string Registry = "ghcr.io";
    public const string Image = "monarch73/servicebroker.net";
    public const string DefaultTag = "6.0.5";
}

/// <summary>Supported SQL Server Service Broker topology provisioning modes.</summary>
public enum ServiceBrokerProvisioningMode
{
    AutoCreate = 0,
    ValidateOnly = 1,
    None = 2,
}

/// <summary>Represents a containerized ServiceBroker.Net.Service broker resource.</summary>
public sealed class ServiceBrokerResource(string name)
    : ContainerResource(name), IResourceWithConnectionString, IResourceWithWaitSupport
{
    public const string HttpEndpointName = "http";
    public const string GrpcEndpointName = "grpc";
    public const int DefaultHttpPort = 5000;
    public const int DefaultGrpcPort = 5001;

    public EndpointReference HttpEndpoint => field ??= new(this, HttpEndpointName);
    public EndpointReference GrpcEndpoint => field ??= new(this, GrpcEndpointName);
    public ReferenceExpression ConnectionStringExpression =>
        ReferenceExpression.Create($"{GrpcEndpoint.Property(EndpointProperty.Url)}");
}
```

```csharp
namespace Aspire.Hosting;

/// <summary>Fluent .NET Aspire hosting extensions for ServiceBrokerResource.</summary>
public static class ServiceBrokerResourceBuilderExtensions
{
    public static IResourceBuilder<ServiceBrokerResource> AddServiceBroker(
        this IDistributedApplicationBuilder builder,
        [ResourceName] string name,
        IResourceBuilder<SqlServerDatabaseResource> database,
        string? imageTag = null,
        int? httpPort = null,
        int? grpcPort = null,
        bool configureEnableBrokerScript = true);

    public static IResourceBuilder<ServiceBrokerResource> WithProvisioningMode(
        this IResourceBuilder<ServiceBrokerResource> builder,
        ServiceBrokerProvisioningMode mode);

    public static IResourceBuilder<ServiceBrokerResource> WithProvisioningMode(
        this IResourceBuilder<ServiceBrokerResource> builder,
        string mode);

    public static IResourceBuilder<ServiceBrokerResource> WithApiKeyAuth(
        this IResourceBuilder<ServiceBrokerResource> builder,
        IResourceBuilder<ParameterResource> apiKey,
        string principal = "aspire-client",
        bool allowAllOperations = true);

    public static IResourceBuilder<ServiceBrokerResource> WithApiKeyHash(
        this IResourceBuilder<ServiceBrokerResource> builder,
        IResourceBuilder<ParameterResource> keySha256,
        string principal = "aspire-client",
        bool allowAllOperations = true);

    public static IResourceBuilder<ServiceBrokerResource> WithManagementReadOnly(
        this IResourceBuilder<ServiceBrokerResource> builder,
        bool enabled = true);

    public static IResourceBuilder<ServiceBrokerResource> WithPayloadInspection(
        this IResourceBuilder<ServiceBrokerResource> builder,
        bool enabled = true);
}
```

### 4.2 `ServiceBroker.Net.Client` (Zero-Aspire Additive Helper)

```csharp
namespace ServiceBroker.Net.Client.Configuration;

/// <summary>Configuration-binding convenience extensions for ServiceBrokerClientOptions.</summary>
public static class ServiceBrokerClientOptionsConfigurationExtensions
{
    public const string DefaultConnectionName = "servicebroker";
    public const string GrpcAddressConfigKey = "ServiceBroker:GrpcAddress";
    public const string ServiceAddressConfigKey = "ServiceBroker:ServiceAddress";

    public static ServiceBrokerClientOptions UseServiceAddressFromConfiguration(
        this ServiceBrokerClientOptions options,
        IConfiguration configuration,
        string connectionName = DefaultConnectionName);
}
```

---

## 5. Execution Rules, 5-Wave Plan & Risk Matrix

1. **Sequential Execution (`Workspace: "inherit"`):** Waves 1–4 execute sequentially via `dotnet-implementer` in `Workspace: "inherit"`. *(Wave 3 and Wave 4 touch largely disjoint files after Wave 2, but run sequentially per repository policy so every wave gate stays deterministic.)*
2. **Dependency Order:** Wave 1 builds & unit-tests the package -> Wave 2 refactors the Aspire sample and proves real Docker/`h2c` gRPC end-to-end -> Wave 3 wires CI/release automation and reference-sync scripts -> Wave 4 authors all NuGet & repo docs/badges -> Wave 5 runs full 7-package gate and parallel dual review.
3. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage/commit/ignore `AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, or `_agent/`.

| Wave | Plan Document | Executor | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-core-hosting-package-and-tests.md`](./wave-1-core-hosting-package-and-tests.md) | `dotnet-implementer` | `src/ServiceBroker.Net.Aspire.Hosting`, `src/ServiceBroker.Net.Aspire.Hosting.Tests`, `Client` zero-Aspire config helper, `ArchitectureGuardTests`, `slnx`/`props`/`.editorconfig`/`ci.yml`. | Format + Release Build + Unit Tests (both test projects) + `NU1903` check |
| **Wave 2** | [`wave-2-sample-refactor-and-live-smoke.md`](./wave-2-sample-refactor-and-live-smoke.md) | `dotnet-implementer` + live smoke | Refactor `samples/ServiceBroker.Net.Aspire/` to `AddServiceBroker(...)` + `.WithReference(broker)`; execute live local Docker/Aspire smoke test (`ENABLE_BROKER`, `/health/ready`, `h2c` `POST /orders`, OTLP). | Aspire Sample Release Build + Live E2E Smoke Verification |
| **Wave 3** | [`wave-3-release-workflow-and-automation.md`](./wave-3-release-workflow-and-automation.md) | `dotnet-implementer` | `.github/workflows/publish-aspire-nuget.yml`, `Directory.Build.props` (`AspireMinVerVersionOverride`), `scripts/New-ReleaseTags.ps1`, `scripts/Update-ReleaseReferences.ps1`. | YAML + SHA validation + PowerShell parse & `-WhatIf` + Local `.nupkg` boundary check |
| **Wave 4** | [`wave-4-documentation-readmes-and-badges.md`](./wave-4-documentation-readmes-and-badges.md) | `dotnet-implementer` | `src/ServiceBroker.Net.Aspire.Hosting/README.md`, `samples/ServiceBroker.Net.Aspire/README.md`, root `README.md` (badge & install snippet), `docs/developer-guide.md`. | Trademark audit + broken-link audit + UTF-8/LF/BOM check + Pack README check |
| **Wave 5** | [`wave-5-release-gate-and-dual-review.md`](./wave-5-release-gate-and-dual-review.md) | Gate + Dual Reviewers (read-only) | Full Release gate, all 7 `.nupkg` boundary audits, Aspire sample build, parallel `dotnet-reviewer` & `dotnet-clean-reviewer` (`PASS`), status closure. | Full Release Gate + 7-Package Audit + Dual `PASS` |

### Risk Matrix

| Risk | Mitigation |
| :--- | :--- |
| `NU1903` transitive advisories from `Aspire.Hosting.SqlServer 17.0.2` | Pin `Microsoft.Bcl.Cryptography 10.0.16` and `YamlDotNet 18.1.2` in `Directory.Packages.props` (`CentralPackageTransitivePinningEnabled=true`); verify zero `NU1903` warnings on restore & pack. |
| `Aspire.Hosting.AppHost` leaking into the NuGet package | Reference strictly `Aspire.Hosting` + `Aspire.Hosting.SqlServer`; enforce forbidden dependency regex (`^Aspire\.Hosting\.AppHost$`) in both `ArchitectureGuardTests` and `publish-aspire-nuget.yml`. |
| Core package contamination (`Aspire.*` leaking into `Client`/`Abstractions`/etc.) | Automated `ArchitectureGuardTests.CoreAssembliesHaveZeroAspireDependencies()` inspects all 8 existing assemblies and `.csproj` files; Aspire tests stay in isolated `ServiceBroker.Net.Aspire.Hosting.Tests`. |
| Cleartext HTTP/2 (`h2c`) gRPC failure through Aspire DCP proxy | Validate real `POST /orders` -> `OrderSubmittedConsumer` end-to-end delivery over dynamic DCP ports during Wave 2 live smoke testing. |
| Plaintext API key leakage or broken `KeySha256` in `WithApiKeyAuth` | Compute SHA-256 hex digest in memory (zeroing UTF-8 buffer via `CryptographicOperations.ZeroMemory`), fail fast in Publish mode directing callers to `WithApiKeyHash(...)`, and configure matching default ACL policy so `ApiKey` mode works out of the box. |
| `Update-ReleaseReferences.ps1` failing after `AppHost/Program.cs` refactor | Wave 3 replaces the obsolete `.AddContainer(...)` regex rule with `ServiceBrokerContainerImageTags.DefaultTag` and verifies via `-WhatIf`. |
| Custom SQL creation script or unusual database name breaking `ENABLE_BROKER` | Escape both `N'...'` and `[...]` identifiers from `database.Resource.DatabaseName`, emit zero `GO` batch separators, and provide `configureEnableBrokerScript: false` opt-out (zero reflection against internal Aspire annotations). |

---

## 6. Open Decisions for Sign-Off (`Q1` – `Q4`)

1. **Q1:** Approve `<RootNamespace>Aspire.Hosting</RootNamespace>` (official Aspire zero-`using` convention, `IDE0130`-clean) vs `<RootNamespace>ServiceBroker.Net.Aspire.Hosting</RootNamespace>`?
2. **Q2:** Approve adding `src/ServiceBroker.Net.Aspire.Hosting` + dedicated `src/ServiceBroker.Net.Aspire.Hosting.Tests` to `ServiceBroker.Net.slnx` and `Directory.Packages.props`?
3. **Q3:** Approve dual `WithApiKeyAuth` (local Run-mode SHA-256 hashing + Publish-mode fail-fast) + `WithApiKeyHash` (Run & Publish manifest-safe SHA-256 parameter binding), with default `allowAllOperations = true` ACL policy?
4. **Q4:** Approve `<ProjectReference>` to `src/ServiceBroker.Net.Aspire.Hosting` in `samples/ServiceBroker.Net.Aspire/AppHost` (with NuGet `dotnet add package` documented in READMEs)?
