# Wave 4 — Package README, Sample README, Root `README.md` Badges & Developer Guide

## Goal
Deliver complete, NuGet-ready documentation for `ServiceBroker.Net.Aspire.Hosting`, update `samples/ServiceBroker.Net.Aspire/README.md`, add the new NuGet badge and install snippet to root `README.md`, and document the `.NET Aspire` hosting integration in `docs/developer-guide.md` with zero third-party trademarks and zero broken links.

## Files to Create / Modify

1. **Create / Finalize `src/ServiceBroker.Net.Aspire.Hosting/README.md`** *(bundled inside the `.nupkg` — all repository links MUST be absolute `https://github.com/Monarch73/ServiceBroker.NET/blob/main/...` URLs so links work on NuGet.org)*:
   - Hero description: Official `.NET Aspire` hosting integration for **ServiceBroker.NET** (MIT-licensed, workload-free Aspire `17.0.2`, zero core dependency leakage).
   - **Installation:**
     ```bash
     dotnet add package ServiceBroker.Net.Aspire.Hosting
     ```
     *(Requires `.NET 10` SDK and Docker Desktop or Podman; no Aspire workload needed.)*
   - **2-Line AppHost Quickstart:**
     ```csharp
     var builder = DistributedApplication.CreateBuilder(args);

     var sqlDb = builder.AddSqlServer("sql").AddDatabase("servicebroker-db", databaseName: "ServiceBroker");
     var broker = builder.AddServiceBroker("servicebroker", sqlDb)
         .WithManagementReadOnly(false);

     builder.AddDotnetProject("publisher-api", "../PublisherApi/PublisherApi.csproj")
         .WithReference(broker)
         .WaitFor(broker);

     await builder.Build().RunAsync();
     ```
   - **Client Wiring (`PublisherApi` / `OrderWorker`):**
     - Show reading `ConnectionStrings:servicebroker` via `options.UseServiceAddressFromConfiguration(builder.Configuration)` (or `builder.Configuration.GetConnectionString("servicebroker")`).
     - Explicitly note that `ServiceBroker.Net.Client` remains **zero-SQL and zero-Aspire**.
   - **What `AddServiceBroker` Configures Automatically:**
     - Idempotent SQL Server `ENABLE_BROKER` creation script using `database.Resource.DatabaseName` (preserving custom creation scripts).
     - `ghcr.io/monarch73/servicebroker.net:<default-tag>` container image (kept in sync per release).
     - Named endpoints `http` (`:5000`, Monitoring WebUI & health, labeled `"Monitoring WebUI"` in Aspire Dashboard) and `grpc` (`:5001`, HTTP/2 data plane, exposed via `ConnectionStringExpression`).
     - HTTP readiness probe `/health/ready` on `http`, `ConnectionStrings__ServiceBroker`, `ServiceBroker__ProvisioningMode=AutoCreate`, `OTEL_SERVICE_NAME`, `.WithOtlpExporter()`, and `.WaitFor(database)`.
   - **Fluent Configuration API Reference Table:**
     - `AddServiceBroker(name, database, imageTag?, httpPort?, grpcPort?)`
     - `WithProvisioningMode(ServiceBrokerProvisioningMode | string)`
     - `WithApiKeyAuth(apiKey, principal?, allowAllOperations?)` — explain local Run-mode SHA-256 hashing (zero plaintext in broker env vars), default ACL policy, and client `AllowInsecureCredentials = true` over local `http://`.
     - `WithApiKeyHash(keySha256, principal?, allowAllOperations?)` — explain Run + Publish/manifest support for pre-hashed 64-char SHA-256 digests.
     - `WithManagementReadOnly(bool enabled = true)`
     - `WithPayloadInspection(bool enabled = true)`
     - Inherited `WithImageTag(string)` & `WithImageRegistry(string)` from Aspire's `ContainerResourceBuilderExtensions`.
   - **Documentation & Resources** (absolute GitHub & NuGet.org links) and MIT License footer.

2. **Modify `samples/ServiceBroker.Net.Aspire/README.md`:**
   - Update Architecture section to describe `AppHost` using `ServiceBroker.Net.Aspire.Hosting` (`builder.AddServiceBroker("servicebroker", sqlDb)` + `.WithReference(broker)`).
   - Note that the sample references `src/ServiceBroker.Net.Aspire.Hosting` via `<ProjectReference>` so the repo validates live source changes, while external AppHost projects install `dotnet add package ServiceBroker.Net.Aspire.Hosting`.
   - Retain a concrete `ghcr.io/monarch73/servicebroker.net:6.0.5` reference in the telemetry note so `scripts/Update-ReleaseReferences.ps1` continues synchronizing the README image tag cleanly.
   - Update Broker WebUI note to reflect dynamic DCP host port clickable via **"Monitoring WebUI"** in the Aspire Dashboard.

3. **Modify root `README.md`:**
   - Add NuGet badge right after `ServiceBroker.Net.EntityFrameworkCore`:
     `[![NuGet - ServiceBroker.Net.Aspire.Hosting](https://img.shields.io/nuget/v/ServiceBroker.Net.Aspire.Hosting?label=NuGet%20Aspire.Hosting&logo=nuget)](https://www.nuget.org/packages/ServiceBroker.Net.Aspire.Hosting)`
   - Update Architectural Comparison table Licensing cell: `all 6 NuGet packages` -> `all 7 NuGet packages`.
   - Under `### 2. Install NuGet Packages`, add:
     `dotnet add package ServiceBroker.Net.Aspire.Hosting      # .NET Aspire AppHost orchestration (SQL + Broker + OTLP)`
   - Under `### NuGet Package READMEs`, append `· [\`ServiceBroker.Net.Aspire.Hosting\`](src/ServiceBroker.Net.Aspire.Hosting/README.md)`.

4. **Modify `docs/developer-guide.md`:**
   - Update intro line (`all 6 NuGet packages` -> `all 7 NuGet packages`).
   - Add `ServiceBroker.Net.Aspire.Hosting` rows to the Namespace Quick Reference table (`Aspire.Hosting` and `Aspire.Hosting.ApplicationModel`) and add `dotnet add package ServiceBroker.Net.Aspire.Hosting` to the install snippet.
   - Add a concise **`.NET Aspire Hosting Integration (ServiceBroker.Net.Aspire.Hosting)`** section demonstrating `AddServiceBroker(...)`, `.WithReference(broker)`, `UseServiceAddressFromConfiguration(...)`, and linking to `src/ServiceBroker.Net.Aspire.Hosting/README.md` and `samples/ServiceBroker.Net.Aspire/README.md`.

## Verification Gate
1. **Trademark Hygiene Audit:** Scan all new and modified files (`src/ServiceBroker.Net.Aspire.Hosting/**`, `src/ServiceBroker.Net.Aspire.Hosting.Tests/**`, `samples/ServiceBroker.Net.Aspire/**`, `.github/workflows/publish-aspire-nuget.yml`, `scripts/*`, `README.md`, `docs/developer-guide.md`) confirming **zero** third-party broker/framework trademarks (`RabbitMQ`, `MassTransit`, `Automatonymous`, `Kafka`, `NServiceBus`, `Rebus`, `Wolverine`, `Azure Service Bus`).
2. **Broken-Link Audit:** Verify `0` broken relative Markdown links in `README.md`, `docs/developer-guide.md`, `samples/ServiceBroker.Net.Aspire/README.md`, and `docs/fullfeature/21/*.md`, and verify `src/ServiceBroker.Net.Aspire.Hosting/README.md` uses absolute `https://` URLs (zero relative links that break on NuGet.org).
3. **Encoding & Line-Ending Audit:** Confirm pure UTF-8 (no BOM), LF (`\n`, zero CRLF), and single trailing LF across all added/modified text files.
4. **Package README Check:** Pack `ServiceBroker.Net.Aspire.Hosting` to temp folder and verify the final `README.md` is bundled cleanly at package root (then delete temp folder).
