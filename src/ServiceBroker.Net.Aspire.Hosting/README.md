# ServiceBroker.Net.Aspire.Hosting

Official **`.NET Aspire`** hosting integration for [**ServiceBroker.NET**](https://github.com/Monarch73/ServiceBroker.NET) — orchestrate a containerized `ServiceBroker.Net.Service` broker backed by SQL Server Service Broker with zero core dependency leakage and zero Aspire workload required (`Aspire.Hosting` `17.0.2`, MIT-licensed).

## Installation

```bash
dotnet add package ServiceBroker.Net.Aspire.Hosting
```

> Requires the [`.NET 10` SDK](https://dotnet.microsoft.com/download/dotnet/10.0) and Docker Desktop or Podman. No `.NET Aspire` workload installation is required.

## Quickstart (`AppHost/Program.cs`)

```csharp
using Aspire.Hosting.ApplicationModel;

IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

IResourceBuilder<SqlServerDatabaseResource> sqlDb = builder
    .AddSqlServer("sql")
    .AddDatabase("servicebroker-db", databaseName: "ServiceBroker");

IResourceBuilder<ServiceBrokerResource> broker = builder
    .AddServiceBroker("servicebroker", sqlDb)
    .WithManagementReadOnly(false);

builder.AddDotnetProject("publisher-api", "../PublisherApi/ServiceBroker.Aspire.PublisherApi.csproj")
    .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
    .WithExternalHttpEndpoints()
    .WithReference(broker)
    .WaitFor(broker);

builder.AddDotnetProject("order-worker", "../OrderWorker/ServiceBroker.Aspire.OrderWorker.csproj")
    .WithHttpEndpoint(env: "ASPNETCORE_HTTP_PORTS")
    .WithReference(broker)
    .WaitFor(broker);

await builder.Build().RunAsync();
```

## Client Wiring (`PublisherApi` / `OrderWorker`)

Calling `.WithReference(broker)` injects the broker's HTTP/2 gRPC endpoint URL into `ConnectionStrings:servicebroker`. Bind it in your client applications using `ServiceBroker.Net.Client`:

```csharp
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;

builder.Services.AddServiceBrokerClient(client =>
{
    client.UseBrokerService(options =>
    {
        options.UseServiceAddressFromConfiguration(builder.Configuration);
        options.ApplicationName = "publisher-api";
    });
});
```

`UseServiceAddressFromConfiguration` resolves the broker address in order: `ConnectionStrings:servicebroker`, `ServiceBroker:GrpcAddress`, then `ServiceBroker:ServiceAddress`. If you prefer reading the value explicitly, call `builder.Configuration.GetConnectionString("servicebroker")`.

> **Zero SQL & Zero Aspire on Clients:** [`ServiceBroker.Net.Client`](https://www.nuget.org/packages/ServiceBroker.Net.Client) and [`ServiceBroker.Net.Abstractions`](https://www.nuget.org/packages/ServiceBroker.Net.Abstractions) have zero `Microsoft.Data.SqlClient` and zero `.NET Aspire` dependencies—client services communicate solely over HTTP/2 gRPC.

## What `AddServiceBroker` Configures Automatically

Calling `builder.AddServiceBroker("servicebroker", sqlDb)` wires the following defaults without boilerplate:

- **Idempotent `ENABLE_BROKER` SQL Script (`bool configureEnableBrokerScript = true`):** Uses `database.Resource.DatabaseName` to configure a single-batch idempotent `CREATE DATABASE` + `SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE` script via Aspire's public `WithCreationScript` API (zero reflection). Set `configureEnableBrokerScript: false` to opt out when supplying your own custom SQL creation script that already enables Service Broker.
- **Container Image:** Runs `ghcr.io/monarch73/servicebroker.net:<default-tag>` (sourced from `ServiceBrokerContainerImageTags`, currently `8.0.0`, kept synchronized with each release).
- **Named Endpoints & Dashboard Labels:**
  - `http` (container port `5000`): Management API, Monitoring WebUI, and health endpoints — labeled **`Monitoring WebUI`** in the Aspire Dashboard.
  - `grpc` (container port `5001`): HTTP/2 gRPC data plane — labeled **`gRPC Data Plane`** (details view) and exposed via `ServiceBrokerResource.ConnectionStringExpression`.
- **Readiness Health Check:** Configures an HTTP readiness probe at `/health/ready` on the `http` endpoint so dependent services using `.WaitFor(broker)` wait until the broker is ready to serve traffic.
- **Environment & Telemetry:** Sets `ConnectionStrings__ServiceBroker` from `database`, `ServiceBroker__ProvisioningMode=AutoCreate`, `OTEL_SERVICE_NAME` to the resource name, calls `.WithOtlpExporter()` so broker traces and metrics flow into the Aspire Dashboard automatically, and calls `.WaitFor(database)`.
- **Transitive Security Pins:** Includes explicit `Microsoft.Bcl.Cryptography` and `YamlDotNet` package references to resolve `NU1903` advisories inherited from `Aspire.Hosting.SqlServer` `17.0.2` for downstream consumers.

## Fluent Configuration API Reference

| Method | Parameters / Defaults | Description |
| :--- | :--- | :--- |
| `AddServiceBroker` | `(name, database, imageTag? = null, httpPort? = null, grpcPort? = null, configureEnableBrokerScript = true)` | Adds a `ServiceBrokerResource` container wired to `database`, endpoints, `/health/ready` probe, OTLP export, `AutoCreate` provisioning, and optional `ENABLE_BROKER` creation script. |
| `WithProvisioningMode` | `(ServiceBrokerProvisioningMode mode)` or `(string mode)` | Sets `ServiceBroker__ProvisioningMode` to `AutoCreate`, `ValidateOnly`, or `None` (case-insensitive for strings). |
| `WithApiKeyAuth` | `(ParameterResource apiKey, string principal = "aspire-client", bool allowAllOperations = true)` | **Local Run mode only.** Hashes the plaintext parameter to a lowercase 64-character SHA-256 hex digest in memory so plaintext keys are never written to container environment variables. Throws `InvalidOperationException` in Publish mode (use `WithApiKeyHash` for deployment manifests). When `allowAllOperations` is `true`, attaches a wildcard ACL policy for `principal`. Over local `http://`, set `options.AllowInsecureCredentials = true` on `ServiceBroker.Net.Client`. |
| `WithApiKeyHash` | `(ParameterResource keySha256, string principal = "aspire-client", bool allowAllOperations = true)` | **Run + Publish modes.** Configures gRPC `ApiKey` authentication using a pre-hashed 64-character hexadecimal SHA-256 digest parameter. Validates the digest format in Run mode and passes the parameter expression through to manifests in Publish mode. When `allowAllOperations` is `true`, attaches a wildcard ACL policy for `principal`. |
| `WithManagementReadOnly` | `(bool enabled = true)` | Sets `ServiceBroker__Management__ReadOnlyMode` to block or allow mutating Management API / Monitoring WebUI operations while preserving live observability. |
| `WithPayloadInspection` | `(bool enabled = true)` | Sets `ServiceBroker__Management__EnablePayloadInspection` to allow or redact raw message payloads in dead-letter peek endpoints and the Monitoring WebUI. |
| `WithImageTag` / `WithImageRegistry` | *(inherited from Aspire `ContainerResourceBuilderExtensions`)* | Overrides the default broker container image tag or container registry host. |

## Securing Local API Key Authentication

```csharp
IResourceBuilder<ParameterResource> apiKey = builder.AddParameter("broker-api-key", secret: true);

IResourceBuilder<ServiceBrokerResource> broker = builder
    .AddServiceBroker("servicebroker", sqlDb)
    .WithApiKeyAuth(apiKey, principal: "orders-app", allowAllOperations: true);
```

When connecting a client over local `http://` (without TLS), `ServiceBroker.Net.Client` requires explicit opt-in via `options.AllowInsecureCredentials = true` alongside your credential provider; in production, always use `https://` with TLS and `WithApiKeyHash` for deployment manifests.

When `allowAllOperations` is `true`, the wildcard ACL grants `AllowSend`, `AllowPublish`, `AllowConsume`, `AllowRequest`, `AllowRegisterEndpoint`, `AllowScheduleSend`, `AllowSchedulePublish` (`*`), and `AllowCancelSchedule` (`true`) for the specified `principal`. Pass `allowAllOperations: false` to supply granular per-endpoint ACL environment variables instead.

## Documentation & Resources

- [ServiceBroker.NET on GitHub](https://github.com/Monarch73/ServiceBroker.NET)
- [Developer Guide](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/developer-guide.md)
- [Configuration & Security Reference](https://github.com/Monarch73/ServiceBroker.NET/blob/main/docs/configuration-and-security-reference.md)
- [Complete `.NET Aspire` Sample](https://github.com/Monarch73/ServiceBroker.NET/blob/main/samples/ServiceBroker.Net.Aspire/README.md)
- [`ServiceBroker.Net.Client` Package README](https://github.com/Monarch73/ServiceBroker.NET/blob/main/src/ServiceBroker.Net.Client/README.md)
- [`ServiceBroker.Net.Aspire.Hosting` on NuGet.org](https://www.nuget.org/packages/ServiceBroker.Net.Aspire.Hosting)
- [`ServiceBroker.Net.Client` on NuGet.org](https://www.nuget.org/packages/ServiceBroker.Net.Client)
- [`ServiceBroker.Net.Abstractions` on NuGet.org](https://www.nuget.org/packages/ServiceBroker.Net.Abstractions)

## License

Released under the [MIT License](https://github.com/Monarch73/ServiceBroker.NET/blob/main/LICENSE).
