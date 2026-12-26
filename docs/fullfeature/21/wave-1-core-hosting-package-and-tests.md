# Wave 1 — Core Hosting Package (`ServiceBroker.Net.Aspire.Hosting`), Client Helper & Unit Tests

## Goal
Create the packable `ServiceBroker.Net.Aspire.Hosting` NuGet library (`net10.0`, C# `14.0`, Aspire `17.0.2`), add the zero-Aspire client configuration convenience helper in `ServiceBroker.Net.Client`, create the isolated fast unit test suite `ServiceBroker.Net.Aspire.Hosting.Tests`, enforce zero Aspire leakage via `ArchitectureGuardTests`, and wire CI coverage.

## Files to Create / Modify

### Part A — Solution, Central Package Management & Style Wiring
1. **Modify `Directory.Packages.props`:**
   - Add:
     - `<PackageVersion Include="Aspire.Hosting" Version="17.0.2" />`
     - `<PackageVersion Include="Aspire.Hosting.SqlServer" Version="17.0.2" />`
     - `<PackageVersion Include="Microsoft.Extensions.Configuration.Abstractions" Version="10.0.16" />`
     - `<PackageVersion Include="YamlDotNet" Version="18.1.2" />` *(transitive `NU1903` pin for `Aspire.Hosting.SqlServer 17.0.2`; `Microsoft.Bcl.Cryptography 10.0.16` is already pinned)*
2. **Modify `Directory.Build.props`:**
   - Add `<MinVerVersionOverride Condition="'$(AspireMinVerVersionOverride)' != '' and '$(MSBuildProjectName)' == 'ServiceBroker.Net.Aspire.Hosting'">$(AspireMinVerVersionOverride)</MinVerVersionOverride>` right after `SagasMinVerVersionOverride`.
3. **Modify `ServiceBroker.Net.slnx`:**
   - Add (alphabetically sorted):
     - `<Project Path="src/ServiceBroker.Net.Aspire.Hosting/ServiceBroker.Net.Aspire.Hosting.csproj" />`
     - `<Project Path="src/ServiceBroker.Net.Aspire.Hosting.Tests/ServiceBroker.Net.Aspire.Hosting.Tests.csproj" />`
4. **Modify `.editorconfig`:**
   - Update `[src/ServiceBroker.Net.Tests/**/*.cs]` (or add `[src/ServiceBroker.Net.Aspire.Hosting.Tests/**/*.cs]`) so `dotnet_diagnostic.CA1707.severity = none` applies to both test projects for `Method_Scenario_ExpectedOutcome` test naming.
5. **Modify `.github/workflows/ci.yml`:**
   - In `build-and-unit-tests`, add a second unit-test step immediately after `Run Unit Tests`:
     ```yaml
     - name: Run Aspire Hosting Unit Tests
       run: dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests --configuration Release --no-build --blame-hang-timeout 60s --filter TestCategory=Unit --verbosity normal
     ```

### Part B — Core Library (`src/ServiceBroker.Net.Aspire.Hosting/`)
Strictly one file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), pure LF, full XML docs on all `public` APIs:

1. **Create `src/ServiceBroker.Net.Aspire.Hosting/ServiceBroker.Net.Aspire.Hosting.csproj`:**
   - `<RootNamespace>Aspire.Hosting</RootNamespace>` *(per D2 / Q1)*
   - `<PackageId>ServiceBroker.Net.Aspire.Hosting</PackageId>`
   - `<Description>Official .NET Aspire hosting integration for ServiceBroker.NET: orchestrates SQL Server with ENABLE_BROKER, ServiceBroker.Net.Service container endpoints, readiness probes, and OpenTelemetry export.</Description>`
   - `<PackageTags>$(PackageTags);aspire;hosting;app-host</PackageTags>`
   - `<IsPackable>true</IsPackable>`, `<EnablePackageValidation>true</EnablePackageValidation>`, `<GenerateDocumentationFile>true</GenerateDocumentationFile>`, `<PackageReadmeFile>README.md</PackageReadmeFile>`, `<MinVerTagPrefix>aspire/v</MinVerTagPrefix>`
   - `<None Include="README.md" Pack="true" PackagePath="\" />` *(create minimal placeholder README in Wave 1 if needed for clean pack/build; fully authored in Wave 4)*
   - `<PackageReference Include="Aspire.Hosting" />`
   - `<PackageReference Include="Aspire.Hosting.SqlServer" />`
   - `<PackageReference Include="MinVer" PrivateAssets="All" />`
   - `<InternalsVisibleTo Include="ServiceBroker.Net.Aspire.Hosting.Tests" />`
   - **Zero** `<ProjectReference>` items and **zero** `Aspire.Hosting.AppHost` references.

2. **Create `src/ServiceBroker.Net.Aspire.Hosting/ApplicationModel/ServiceBrokerContainerImageTags.cs`:**
   - `namespace Aspire.Hosting.ApplicationModel;`
   - `public static class ServiceBrokerContainerImageTags`
   - Constants:
     - `public const string Registry = "ghcr.io";`
     - `public const string Image = "monarch73/servicebroker.net";`
     - `public const string DefaultTag = "6.0.5";`

3. **Create `src/ServiceBroker.Net.Aspire.Hosting/ApplicationModel/ServiceBrokerProvisioningMode.cs`:**
   - `namespace Aspire.Hosting.ApplicationModel;`
   - `public enum ServiceBrokerProvisioningMode { AutoCreate = 0, ValidateOnly = 1, None = 2 }`

4. **Create `src/ServiceBroker.Net.Aspire.Hosting/ApplicationModel/ServiceBrokerResource.cs`:**
   - `namespace Aspire.Hosting.ApplicationModel;`
   - `public sealed class ServiceBrokerResource(string name) : ContainerResource(name), IResourceWithConnectionString, IResourceWithWaitSupport`
   - Constants: `HttpEndpointName = "http"`, `GrpcEndpointName = "grpc"`, `DefaultHttpPort = 5000`, `DefaultGrpcPort = 5001`.
   - Properties using C# 14 `field`:
     - `public EndpointReference HttpEndpoint => field ??= new(this, HttpEndpointName);`
     - `public EndpointReference GrpcEndpoint => field ??= new(this, GrpcEndpointName);`
     - `public ReferenceExpression ConnectionStringExpression => ReferenceExpression.Create($"{GrpcEndpoint.Property(EndpointProperty.Url)}");`

5. **Create `src/ServiceBroker.Net.Aspire.Hosting/Internal/ServiceBrokerDatabaseScriptBuilder.cs`:**
   - `namespace Aspire.Hosting.Internal;`
   - `internal static class ServiceBrokerDatabaseScriptBuilder`
   - Constants: `MaxSqlIdentifierLength = 128`.
   - `public static string BuildEnableBrokerScript(string databaseName)`:
     - Validates `!string.IsNullOrWhiteSpace(databaseName)` and `databaseName.Length <= MaxSqlIdentifierLength` (throws `ArgumentException`).
     - Escapes `string literal = databaseName.Replace("'", "''", StringComparison.Ordinal);` and `string bracketed = databaseName.Replace("]", "]]", StringComparison.Ordinal);`.
     - Emits single-batch semicolon-terminated T-SQL (zero `GO`):
       ```sql
       IF DB_ID(N'<literal>') IS NULL
       BEGIN
           CREATE DATABASE [<bracketed>];
       END;
       IF (SELECT is_broker_enabled FROM sys.databases WHERE name = N'<literal>') = 0
       BEGIN
           ALTER DATABASE [<bracketed>] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;
       END;
       ```

6. **Create `src/ServiceBroker.Net.Aspire.Hosting/Internal/ServiceBrokerApiKeyConfigurationState.cs`:**
   - `namespace Aspire.Hosting.Internal;`
   - `internal sealed class ServiceBrokerApiKeyConfigurationState : IResourceAnnotation`
   - Holds `private int _nextApiKeyIndex;` and `private int _nextPolicyIndex;` with `public int AllocateApiKeyIndex() => _nextApiKeyIndex++;` and `public int AllocatePolicyIndex() => _nextPolicyIndex++;`.

7. **Create `src/ServiceBroker.Net.Aspire.Hosting/Internal/ServiceBrokerApiKeyHasher.cs`:**
   - `namespace Aspire.Hosting.Internal;`
   - `internal static class ServiceBrokerApiKeyHasher`
   - `public const int Sha256HexLength = 64;`
   - `public static string ComputeLowerSha256Hex(string rawApiKey)`:
     - Validates `!string.IsNullOrWhiteSpace(rawApiKey)`.
     - Encodes UTF-8 into `stackalloc` (<= 256 bytes) or `ArrayPool<byte>.Shared.Rent`, computes `SHA256.HashData`, formats lowercase hex via `Convert.ToHexStringLower`, and zeroes temporary byte buffers in `finally` with `CryptographicOperations.ZeroMemory`.
   - `public static bool IsValidSha256Hex(string? value)`:
     - Checks length `== 64` and every char `char.IsAsciiHexDigit(c)`.

8. **Create `src/ServiceBroker.Net.Aspire.Hosting/ServiceBrokerResourceBuilderExtensions.cs`:**
   - `namespace Aspire.Hosting;`
   - `public static class ServiceBrokerResourceBuilderExtensions`
   - Implement:
     - `AddServiceBroker(this IDistributedApplicationBuilder builder, [ResourceName] string name, IResourceBuilder<SqlServerDatabaseResource> database, string? imageTag = null, int? httpPort = null, int? grpcPort = null, bool configureEnableBrokerScript = true)`:
       - Guard clauses: null checks on `builder`, `database`; non-whitespace on `name`; if `imageTag is not null`, non-whitespace; port range `1..65535`; if both `httpPort` and `grpcPort` are provided and equal, throw `ArgumentException`.
       - When `configureEnableBrokerScript` is `true` (default), attach the idempotent `ENABLE_BROKER` script on `database` via public `database.WithCreationScript(ServiceBrokerDatabaseScriptBuilder.BuildEnableBrokerScript(database.Resource.DatabaseName))` (zero reflection against internal `SqlServerCreateDatabaseScriptAnnotation`). When `false`, leave any user-provided creation script untouched.
       - Build `ServiceBrokerResource` with:
         - `.WithImage(ServiceBrokerContainerImageTags.Image, imageTag ?? ServiceBrokerContainerImageTags.DefaultTag)`
         - `.WithImageRegistry(ServiceBrokerContainerImageTags.Registry)`
         - `.WithHttpEndpoint(port: httpPort, targetPort: ServiceBrokerResource.DefaultHttpPort, name: ServiceBrokerResource.HttpEndpointName)`
         - `.WithHttpEndpoint(port: grpcPort, targetPort: ServiceBrokerResource.DefaultGrpcPort, name: ServiceBrokerResource.GrpcEndpointName)`
         - `.WithUrlForEndpoint(ServiceBrokerResource.HttpEndpointName, static url => url.DisplayText = "Monitoring WebUI")`
         - `.WithUrlForEndpoint(ServiceBrokerResource.GrpcEndpointName, static url => { url.DisplayText = "gRPC Data Plane"; url.DisplayLocation = UrlDisplayLocation.DetailsOnly; })`
         - `.WithHttpHealthCheck("/health/ready", endpointName: ServiceBrokerResource.HttpEndpointName)`
         - `.WithEnvironment("ConnectionStrings__ServiceBroker", database)`
         - `.WithEnvironment("ServiceBroker__ProvisioningMode", nameof(ServiceBrokerProvisioningMode.AutoCreate))`
         - `.WithEnvironment("OTEL_SERVICE_NAME", name)`
         - `.WithOtlpExporter()`
         - `.WaitFor(database)`
     - `WithProvisioningMode(this IResourceBuilder<ServiceBrokerResource> builder, ServiceBrokerProvisioningMode mode)`:
       - Validates `Enum.IsDefined(mode)` (throws `ArgumentOutOfRangeException`).
       - Sets `ServiceBroker__ProvisioningMode` to `mode.ToString()`.
     - `WithProvisioningMode(this IResourceBuilder<ServiceBrokerResource> builder, string mode)`:
       - Validates non-whitespace and `Enum.TryParse<ServiceBrokerProvisioningMode>(mode.Trim(), ignoreCase: true, out var parsed) && Enum.IsDefined(parsed)` (throws `ArgumentException` listing valid values on invalid input).
       - Delegates to enum overload.
     - `WithManagementReadOnly(this IResourceBuilder<ServiceBrokerResource> builder, bool enabled = true)`:
       - Sets `ServiceBroker__Management__ReadOnlyMode` to `enabled ? "true" : "false"`.
     - `WithPayloadInspection(this IResourceBuilder<ServiceBrokerResource> builder, bool enabled = true)`:
       - Sets `ServiceBroker__Management__EnablePayloadInspection` to `enabled ? "true" : "false"`.
     - `WithApiKeyAuth(this IResourceBuilder<ServiceBrokerResource> builder, IResourceBuilder<ParameterResource> apiKey, string principal = "aspire-client", bool allowAllOperations = true)`:
       - Validates `builder`, `apiKey`, and non-whitespace `principal`.
       - Obtains/creates `ServiceBrokerApiKeyConfigurationState` annotation on `builder.Resource`; allocates `int keyIndex = state.AllocateApiKeyIndex()`.
       - Sets static env vars: `ServiceBroker__Security__Grpc__Mode = "ApiKey"`, `ServiceBroker__Security__Grpc__ApiKeys__{keyIndex}__Principal = principal`, `ServiceBroker__Security__Grpc__ApiKeys__{keyIndex}__Enabled = "true"`.
       - Attaches async `.WithEnvironment(async context => ...)`:
         - If `context.ExecutionContext.IsPublishMode`, throws `InvalidOperationException("WithApiKeyAuth hashes a plaintext ParameterResource at run time and cannot be used in publish mode. Use WithApiKeyHash with a pre-hashed 64-character SHA-256 ParameterResource for deployment manifests.")`.
         - Resolves `string? rawKey = await apiKey.Resource.GetValueAsync(context.CancellationToken)`.
         - If `string.IsNullOrWhiteSpace(rawKey)`, throws `InvalidOperationException($"API key parameter '{apiKey.Resource.Name}' resolved to an empty value.")`.
         - Sets `context.EnvironmentVariables[$"ServiceBroker__Security__Grpc__ApiKeys__{keyIndex}__KeySha256"] = ServiceBrokerApiKeyHasher.ComputeLowerSha256Hex(rawKey)`.
       - If `allowAllOperations`, calls private `ApplyWildcardPolicy(builder, state.AllocatePolicyIndex(), principal)` wiring all 8 `EndpointAclRule` fields (`AllowSend__0="*"`, `AllowPublish__0="*"`, `AllowConsume__0="*"`, `AllowRequest__0="*"`, `AllowRegisterEndpoint__0="*"`, `AllowScheduleSend__0="*"`, `AllowSchedulePublish__0="*"`, `AllowCancelSchedule="true"`).
     - `WithApiKeyHash(this IResourceBuilder<ServiceBrokerResource> builder, IResourceBuilder<ParameterResource> keySha256, string principal = "aspire-client", bool allowAllOperations = true)`:
       - Same validation, key index allocation, `Mode = "ApiKey"`, `Principal`, `Enabled`, and optional wildcard policy.
       - Attaches async `.WithEnvironment(async context => ...)`:
         - In Publish mode: assigns `context.EnvironmentVariables[$"ServiceBroker__Security__Grpc__ApiKeys__{keyIndex}__KeySha256"] = keySha256.Resource`.
         - In Run mode: resolves `string? hex = await keySha256.Resource.GetValueAsync(context.CancellationToken)`, validates `ServiceBrokerApiKeyHasher.IsValidSha256Hex(hex)` (throwing `InvalidOperationException` naming `keySha256.Resource.Name` without echoing the value on failure), and sets lowercase `hex!.ToLowerInvariant()`.

### Part C — Zero-Aspire Client Convenience Helper (`src/ServiceBroker.Net.Client/`)
1. **Modify `src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj`:**
   - Add `<PackageReference Include="Microsoft.Extensions.Configuration.Abstractions" />` (already transitively present via `Microsoft.Extensions.Hosting.Abstractions`; making it explicit keeps dependencies clean).
2. **Create `src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptionsConfigurationExtensions.cs`:**
   - `namespace ServiceBroker.Net.Client.Configuration;`
   - `UseServiceAddressFromConfiguration(this ServiceBrokerClientOptions options, IConfiguration configuration, string connectionName = DefaultConnectionName)`:
     - Validates `options`, `configuration`, and non-whitespace `connectionName`.
     - Resolution precedence:
       1. `configuration.GetConnectionString(connectionName)` (i.e., `ConnectionStrings:{connectionName}`)
       2. `configuration["ServiceBroker:GrpcAddress"]`
       3. `configuration["ServiceBroker:ServiceAddress"]`
     - First non-whitespace value wins. Trims whitespace, validates `Uri.TryCreate(trimmed, UriKind.Absolute, out Uri? uri)` and `uri.Scheme` is `http` or `https` (case-insensitive). On invalid URI, throws `ServiceBrokerConfigurationException` identifying ONLY the configuration key name (never printing the raw value).
     - If all keys are null/whitespace, leaves `options.ServiceAddress` unchanged and returns `options`.
3. **Create `src/ServiceBroker.Net.Tests/Unit/ServiceBrokerClientOptionsConfigurationExtensionsTests.cs`:**
   - `[TestCategory(TestCategories.Unit)]` tests verifying precedence (`ConnectionStrings:<name>` > `ServiceBroker:GrpcAddress` > `ServiceBroker:ServiceAddress`), custom `connectionName`, `https://` support, default retention when unset, invalid URI & non-HTTP(S) scheme (`ftp://`) rejection without leaking raw value, and null/whitespace argument guards.

### Part D — Isolated Aspire Hosting Unit Tests (`src/ServiceBroker.Net.Aspire.Hosting.Tests/`)
1. **Create `src/ServiceBroker.Net.Aspire.Hosting.Tests/ServiceBroker.Net.Aspire.Hosting.Tests.csproj`:**
   - `<IsPackable>false</IsPackable>`, `<IsTestProject>true</IsTestProject>`
   - `<ProjectReference Include="..\ServiceBroker.Net.Aspire.Hosting\ServiceBroker.Net.Aspire.Hosting.csproj" />`
   - `<PackageReference Include="MSTest" />`, `<PackageReference Include="coverlet.collector" />`
   - `<Using Include="Microsoft.VisualStudio.TestTools.UnitTesting" />`
2. **Create `src/ServiceBroker.Net.Aspire.Hosting.Tests/ServiceBrokerHostingResourceTests.cs`:**
   - `[TestCategory("Unit")]`, uses `DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true })` (zero Docker, zero DCP startup) and evaluates `EnvironmentCallbackAnnotation` with `EnvironmentCallbackContext` (both Run and Publish `DistributedApplicationExecutionContext`):
     - Default `AddServiceBroker` verifies container registry (`ghcr.io`), image (`monarch73/servicebroker.net`), default tag (`ServiceBrokerContainerImageTags.DefaultTag`), `http` (`targetPort: 5000`) & `grpc` (`targetPort: 5001`) endpoints, optional fixed `httpPort`/`grpcPort`, equal-port/out-of-range-port exceptions, `ConnectionStringExpression` referencing `grpc` URL, Dashboard URL annotations (`Monitoring WebUI`, `gRPC Data Plane` `DetailsOnly`), `/health/ready` HTTP health check annotation on `http`, `WaitAnnotation` on `database`, `ConnectionStrings__ServiceBroker`, `ServiceBroker__ProvisioningMode=AutoCreate`, `OTEL_SERVICE_NAME`, and `OtlpExporterAnnotation` / OTLP callback presence.
     - `ENABLE_BROKER` script tests: default DB name, custom DB name with `'` and `]` characters (`my'broker]db`), `configureEnableBrokerScript: false` leaving an existing user-attached `WithCreationScript(...)` untouched, rejecting empty / > 128-char DB names, and emitting zero `GO`.
     - `WithProvisioningMode` (enum & case-insensitive string + invalid string/enum rejection), `WithManagementReadOnly` (`true`/`false`), `WithPayloadInspection` (`true`/`false`), native `WithImageTag` & `WithImageRegistry` preserving repository path.
     - `WithApiKeyAuth` in Run mode: verifies `Mode=ApiKey`, `Principal`, `Enabled=true`, exact lowercase 64-char SHA-256 hex digest (matching `SHA256.HashData` and NOT containing plaintext), wildcard ACL policy (`allowAllOperations: true`) vs omitted policy (`allowAllOperations: false`), multiple calls producing sequential indices `0` and `1`, empty parameter rejection, and Publish mode throwing `InvalidOperationException`.
     - `WithApiKeyHash`: verifies Run mode accepts valid 64-char hex (normalized lowercase), rejects non-hex/wrong-length without leaking value, and Publish mode binds `ParameterResource` directly without throwing.

### Part E — Architecture Isolation Guards (`src/ServiceBroker.Net.Tests/Unit/ArchitectureGuardTests.cs`)
- Add `CoreAssembliesHaveZeroAspireDependencies()` verifying all 8 existing assemblies (`Abstractions`, `Client`, `Service`, `Sagas`, `Outbox.Abstractions`, `EntityFrameworkCore`, `Testing`, `TestBench`) and their `.csproj` files contain zero `Aspire.` or `ServiceBroker.Net.Aspire` references, and `ServiceBroker.Net.Tests.csproj` contains zero `Aspire.` references.
- Add `AspireHostingProjectHasZeroCoreProjectAndAppHostDependencies()` inspecting `src/ServiceBroker.Net.Aspire.Hosting/ServiceBroker.Net.Aspire.Hosting.csproj` confirming zero `<ProjectReference>` items, zero `Aspire.Hosting.AppHost` / `Microsoft.Data.SqlClient` / `Grpc.*` / `EntityFrameworkCore` references, and required `Aspire.Hosting` + `Aspire.Hosting.SqlServer` references.

## Verification Gate
1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet restore ServiceBroker.Net.slnx` and verify **zero** `NU1903` warnings.
3. Run `dotnet format ServiceBroker.Net.slnx --verify-no-changes --no-restore`.
4. Run `dotnet build ServiceBroker.Net.slnx --configuration Release --no-restore` (`0 Warning(s), 0 Error(s)`).
5. Run `dotnet test src/ServiceBroker.Net.Aspire.Hosting.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal`.
6. Run `dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit --verbosity normal` (confirming `ArchitectureGuardTests` and `ServiceBrokerClientOptionsConfigurationExtensionsTests` pass).
