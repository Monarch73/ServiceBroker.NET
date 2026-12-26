# Wave 2 — Refactor Aspire Sample & Live End-to-End Smoke Verification

## Goal
Replace the manual SQL `ENABLE_BROKER` script, container coordinates, port wiring, health check, and OTLP boilerplate in `samples/ServiceBroker.Net.Aspire/` with `ServiceBroker.Net.Aspire.Hosting`, verify a clean `Release` build (`0 Warning(s), 0 Error(s)`), and execute a live local Docker/Aspire smoke test confirming `ENABLE_BROKER`, `/health/ready`, cleartext HTTP/2 (`h2c`) gRPC proxying through Aspire DCP, and OTLP telemetry correlation.

## Files to Modify
1. **Modify `samples/ServiceBroker.Net.Aspire/AppHost/ServiceBroker.Aspire.AppHost.csproj`:**
   - Remove redundant direct `<PackageReference Include="Aspire.Hosting.SqlServer" />` (now transitively provided by `ServiceBroker.Net.Aspire.Hosting`, or keep explicit if needed — prefer letting `ServiceBroker.Net.Aspire.Hosting` supply it cleanly while verifying zero `NU1903` warnings!).
   - Keep `<PackageReference Include="Aspire.Hosting.AppHost" Version="17.0.2" />` and `<PackageReference Include="Aspire.Hosting.Dotnet" Version="17.0.2" />`.
   - Add `<ProjectReference Include="..\..\..\src\ServiceBroker.Net.Aspire.Hosting\ServiceBroker.Net.Aspire.Hosting.csproj" />` with an XML comment noting external consumers install `ServiceBroker.Net.Aspire.Hosting` from NuGet.org.
   - Verify whether `Microsoft.Bcl.Cryptography` and `YamlDotNet` manual pins in `AppHost.csproj` are still needed or already resolved cleanly via `ServiceBroker.Net.Aspire.Hosting` (remove redundant pins only if `dotnet restore` + `dotnet build` report zero `NU1903` warnings).
2. **Modify `samples/ServiceBroker.Net.Aspire/AppHost/Program.cs`:**
   - Replace the 38-line manual boilerplate with the crisp official hosting API:
     ```csharp
     IDistributedApplicationBuilder builder = DistributedApplication.CreateBuilder(args);

     IResourceBuilder<SqlServerDatabaseResource> sqlDb = builder
         .AddSqlServer("sql")
         .AddDatabase("servicebroker-db", databaseName: "ServiceBroker");

     IResourceBuilder<ServiceBrokerResource> broker = builder
         .AddServiceBroker("servicebroker", sqlDb)
         .WithManagementReadOnly(false);

     builder.AddDotnetProject("publisher-api", "../PublisherApi/ServiceBroker.Aspire.PublisherApi.csproj")
         .WithReference(broker)
         .WaitFor(broker);

     builder.AddDotnetProject("order-worker", "../OrderWorker/ServiceBroker.Aspire.OrderWorker.csproj")
         .WithReference(broker)
         .WaitFor(broker);

     await builder.Build().RunAsync();
     ```
   - Notice: zero manual `ENABLE_BROKER` SQL, zero hardcoded image tag/ports, zero manual `ConnectionStrings__ServiceBroker`, `ServiceBroker__ProvisioningMode`, `OTEL_SERVICE_NAME`, `.WithOtlpExporter()`, or `/health/ready` boilerplate!
3. **Modify `samples/ServiceBroker.Net.Aspire/PublisherApi/Program.cs`:**
   - Update broker address lookup to consume Aspire's `.WithReference(broker)` connection string first (with `ServiceBroker:GrpcAddress` fallback):
     ```csharp
     string grpcAddress = builder.Configuration.GetConnectionString("servicebroker")
         ?? builder.Configuration["ServiceBroker:GrpcAddress"]
         ?? "http://localhost:5001";
     ```
4. **Modify `samples/ServiceBroker.Net.Aspire/OrderWorker/Program.cs`:**
   - Same `.WithReference(broker)` lookup:
     ```csharp
     string grpcAddress = builder.Configuration.GetConnectionString("servicebroker")
         ?? builder.Configuration["ServiceBroker:GrpcAddress"]
         ?? "http://localhost:5001";
     ```

## Live Smoke Verification Procedure (Docker Required)
1. Confirm `dotnet build samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx --configuration Release` succeeds with `0 Warning(s), 0 Error(s)` and zero `NU1903` advisories.
2. Start the sample locally (`dotnet run --project samples/ServiceBroker.Net.Aspire/AppHost`) against local Docker Desktop:
   - Confirm SQL Server starts and the `ServiceBroker` database initializes with `is_broker_enabled = 1`.
   - Confirm `servicebroker` container reaches healthy status (`/health/ready` returns `200 OK`) and exposes the `"Monitoring WebUI"` endpoint in Aspire Dashboard.
   - Confirm `publisher-api` and `order-worker` start after `WaitFor(broker)` and connect over cleartext HTTP/2 (`h2c`) through Aspire DCP's dynamically allocated `grpc` endpoint URI (`ConnectionStrings__servicebroker`) with zero manual port overrides.
   - Send `POST /orders` (`{"orderId":"ORD-ASPIRE-21","totalAmount":49.95}`) to `publisher-api` -> assert `202 Accepted`.
   - Confirm `order-worker` logs `"Processed OrderSubmitted ORD-ASPIRE-21"` and `GET /api/v1/diagnostics/overview` on the broker's HTTP endpoint shows active gRPC stream(s) and zero DLQ messages.
   - Confirm OTLP traces/metrics appear in the Aspire Dashboard (if running interactively) or zero OTLP export errors in broker/app logs.
3. Stop `AppHost` cleanly and verify all disposable Aspire containers are torn down with zero leaked containers.

## Edge Cases to Explicitly Observe During Smoke Test
- **HTTP/2 (`h2c`) over DCP Proxy:** If `Grpc.Net.Client` encounters any HTTP/1.1 downgrade through DCP proxy, inspect `EndpointAnnotation.Transport` (`"http"` vs `"http2"`) and confirm `AppContext` / `SocketsHttpHandler` HTTP/2 prior-knowledge negotiates cleanly with `ServiceBroker.Net.Service`'s `HttpProtocols.Http2` listener.
- **Database Creation Timing:** Confirm `WaitFor(database)` waits until `WithCreationScript` (`ENABLE_BROKER`) completes before `ServiceBroker.Net.Service` runs `AutoCreate` provisioning (zero startup race errors).

## Verification Gate
1. `dotnet build samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`).
2. Live smoke test confirms `POST /orders` -> `202 Accepted` -> `OrderSubmittedConsumer` delivery over DCP-proxied `h2c` gRPC + healthy `/health/ready` + clean teardown.
3. Main solution sanity: `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore` and `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore`.
