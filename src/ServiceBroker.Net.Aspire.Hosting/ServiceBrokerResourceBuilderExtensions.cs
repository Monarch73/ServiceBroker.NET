using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Internal;

namespace Aspire.Hosting;

/// <summary>
/// Fluent .NET Aspire hosting extensions for registering and configuring <see cref="ServiceBrokerResource"/> containers.
/// </summary>
public static class ServiceBrokerResourceBuilderExtensions
{
    private const int MinPort = 1;
    private const int MaxPort = 65535;
    private const string ProvisioningModeEnvVar = "ServiceBroker__ProvisioningMode";
    private const string GrpcSecurityModeEnvVar = "ServiceBroker__Security__Grpc__Mode";
    private const string DefaultApiKeyPrincipal = "aspire-client";

    /// <summary>
    /// Adds a containerized <c>ServiceBroker.Net.Service</c> broker resource wired to <paramref name="database"/>,
    /// optionally configuring an idempotent SQL Server Service Broker (<c>ENABLE_BROKER</c>) creation script,
    /// HTTP/gRPC endpoints, readiness health check, Dashboard URL labels, and OpenTelemetry OTLP export.
    /// </summary>
    /// <param name="builder">The distributed application builder.</param>
    /// <param name="name">The resource name for the broker container.</param>
    /// <param name="database">The SQL Server database resource storing Service Broker queues and metadata.</param>
    /// <param name="imageTag">Optional container image tag overriding <see cref="ServiceBrokerContainerImageTags.DefaultTag"/>.</param>
    /// <param name="httpPort">Optional fixed host port for the HTTP Management API and Monitoring WebUI endpoint (container port <c>5000</c>).</param>
    /// <param name="grpcPort">Optional fixed host port for the gRPC data-plane endpoint (container port <c>5001</c>).</param>
    /// <param name="configureEnableBrokerScript">
    /// When <see langword="true"/> (default), configures an idempotent <c>ENABLE_BROKER</c> creation script on <paramref name="database"/>
    /// via <c>WithCreationScript</c>. Set to <see langword="false"/> when supplying a custom creation script that already enables Service Broker.
    /// </param>
    /// <returns>A resource builder for configuring the added <see cref="ServiceBrokerResource"/>.</returns>
    public static IResourceBuilder<ServiceBrokerResource> AddServiceBroker(
        this IDistributedApplicationBuilder builder,
        [ResourceName] string name,
        IResourceBuilder<SqlServerDatabaseResource> database,
        string? imageTag = null,
        int? httpPort = null,
        int? grpcPort = null,
        bool configureEnableBrokerScript = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(database);

        if (imageTag is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(imageTag);
        }

        ValidatePort(httpPort, nameof(httpPort));
        ValidatePort(grpcPort, nameof(grpcPort));

        if (httpPort.HasValue && grpcPort.HasValue && httpPort.Value == grpcPort.Value)
        {
            throw new ArgumentException(
                $"'{nameof(httpPort)}' and '{nameof(grpcPort)}' must specify distinct port numbers.",
                nameof(grpcPort));
        }

        if (configureEnableBrokerScript)
        {
            string script = ServiceBrokerDatabaseScriptBuilder.BuildEnableBrokerScript(database.Resource.DatabaseName);
            database.WithCreationScript(script);
        }

        ServiceBrokerResource resource = new(name);

        return builder.AddResource(resource)
            .WithImage(ServiceBrokerContainerImageTags.Image, imageTag ?? ServiceBrokerContainerImageTags.DefaultTag)
            .WithImageRegistry(ServiceBrokerContainerImageTags.Registry)
            .WithHttpEndpoint(port: httpPort, targetPort: ServiceBrokerResource.DefaultHttpPort, name: ServiceBrokerResource.HttpEndpointName)
            .WithHttpEndpoint(port: grpcPort, targetPort: ServiceBrokerResource.DefaultGrpcPort, name: ServiceBrokerResource.GrpcEndpointName)
            .WithUrlForEndpoint(ServiceBrokerResource.HttpEndpointName, static url => url.DisplayText = "Monitoring WebUI")
            .WithUrlForEndpoint(ServiceBrokerResource.GrpcEndpointName, static url =>
            {
                url.DisplayText = "gRPC Data Plane";
                url.DisplayLocation = UrlDisplayLocation.DetailsOnly;
            })
            .WithHttpHealthCheck("/health/ready", endpointName: ServiceBrokerResource.HttpEndpointName)
            .WithEnvironment("ConnectionStrings__ServiceBroker", database)
            .WithEnvironment(ProvisioningModeEnvVar, nameof(ServiceBrokerProvisioningMode.AutoCreate))
            .WithOtlpExporter()
            .WithEnvironment("OTEL_SERVICE_NAME", name)
            .WaitFor(database);
    }

    /// <summary>
    /// Configures the SQL Server Service Broker topology provisioning mode for the broker container.
    /// </summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="mode">The provisioning mode to apply on startup.</param>
    /// <returns>The updated <see cref="IResourceBuilder{ServiceBrokerResource}"/>.</returns>
    public static IResourceBuilder<ServiceBrokerResource> WithProvisioningMode(
        this IResourceBuilder<ServiceBrokerResource> builder,
        ServiceBrokerProvisioningMode mode)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (!Enum.IsDefined(mode))
        {
            throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unsupported ServiceBroker provisioning mode.");
        }

        return builder.WithEnvironment(ProvisioningModeEnvVar, mode.ToString());
    }

    /// <summary>
    /// Configures the SQL Server Service Broker topology provisioning mode from a case-insensitive string value.
    /// </summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="mode">One of <c>AutoCreate</c>, <c>ValidateOnly</c>, or <c>None</c> (case-insensitive).</param>
    /// <returns>The updated <see cref="IResourceBuilder{ServiceBrokerResource}"/>.</returns>
    public static IResourceBuilder<ServiceBrokerResource> WithProvisioningMode(
        this IResourceBuilder<ServiceBrokerResource> builder,
        string mode)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(mode);

        if (!Enum.TryParse(mode.Trim(), ignoreCase: true, out ServiceBrokerProvisioningMode parsed)
            || !Enum.IsDefined(parsed))
        {
            string validValues = string.Join(", ", Enum.GetNames<ServiceBrokerProvisioningMode>());
            throw new ArgumentException(
                $"Invalid ServiceBroker provisioning mode '{mode}'. Valid values are: {validValues}.",
                nameof(mode));
        }

        return builder.WithProvisioningMode(parsed);
    }

    /// <summary>
    /// Enables or disables read-only mode on the Management API and Monitoring WebUI,
    /// blocking mutating operations while preserving live observability.
    /// </summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="enabled"><see langword="true"/> to enable read-only mode; <see langword="false"/> to allow mutations.</param>
    /// <returns>The updated <see cref="IResourceBuilder{ServiceBrokerResource}"/>.</returns>
    public static IResourceBuilder<ServiceBrokerResource> WithManagementReadOnly(
        this IResourceBuilder<ServiceBrokerResource> builder,
        bool enabled = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithEnvironment("ServiceBroker__Management__ReadOnlyMode", enabled ? "true" : "false");
    }

    /// <summary>
    /// Enables or disables raw message payload inspection in dead-letter peek endpoints and the Monitoring WebUI.
    /// </summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="enabled"><see langword="true"/> to allow payload inspection; <see langword="false"/> to redact payloads.</param>
    /// <returns>The updated <see cref="IResourceBuilder{ServiceBrokerResource}"/>.</returns>
    public static IResourceBuilder<ServiceBrokerResource> WithPayloadInspection(
        this IResourceBuilder<ServiceBrokerResource> builder,
        bool enabled = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithEnvironment("ServiceBroker__Management__EnablePayloadInspection", enabled ? "true" : "false");
    }

    /// <summary>
    /// Enables gRPC API key authentication by hashing a plaintext <see cref="ParameterResource"/> value to a
    /// lowercase 64-character SHA-256 hex digest in memory during local Run mode.
    /// Plaintext API keys are never written into container environment variables.
    /// In Publish mode, throws <see cref="InvalidOperationException"/> directing callers to <see cref="WithApiKeyHash"/>.
    /// </summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="apiKey">The parameter holding the plaintext API key for local development runs.</param>
    /// <param name="principal">The logical principal identifier assigned when this key authenticates.</param>
    /// <param name="allowAllOperations">When <see langword="true"/>, attaches an allow-all wildcard ACL policy for <paramref name="principal"/>.</param>
    /// <returns>The updated <see cref="IResourceBuilder{ServiceBrokerResource}"/>.</returns>
    public static IResourceBuilder<ServiceBrokerResource> WithApiKeyAuth(
        this IResourceBuilder<ServiceBrokerResource> builder,
        IResourceBuilder<ParameterResource> apiKey,
        string principal = DefaultApiKeyPrincipal,
        bool allowAllOperations = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(apiKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal);

        ServiceBrokerApiKeyConfigurationState state = GetOrAddApiKeyState(builder.Resource);
        int keyIndex = state.AllocateApiKeyIndex();
        string keyPrefix = $"ServiceBroker__Security__Grpc__ApiKeys__{keyIndex}__";

        builder
            .WithEnvironment(GrpcSecurityModeEnvVar, "ApiKey")
            .WithEnvironment($"{keyPrefix}Principal", principal)
            .WithEnvironment($"{keyPrefix}Enabled", "true")
            .WithEnvironment(async context =>
            {
                if (context.ExecutionContext.IsPublishMode)
                {
                    throw new InvalidOperationException(
                        "WithApiKeyAuth hashes a plaintext ParameterResource at run time and cannot be used in publish mode. Use WithApiKeyHash with a pre-hashed 64-character SHA-256 ParameterResource for deployment manifests.");
                }

                string? rawKey = await apiKey.Resource.GetValueAsync(context.CancellationToken);
                if (string.IsNullOrWhiteSpace(rawKey))
                {
                    throw new InvalidOperationException(
                        $"API key parameter '{apiKey.Resource.Name}' resolved to an empty value.");
                }

                context.EnvironmentVariables[$"{keyPrefix}KeySha256"] =
                    ServiceBrokerApiKeyHasher.ComputeLowerSha256Hex(rawKey);
            });

        if (allowAllOperations)
        {
            ApplyWildcardPolicy(builder, state.AllocatePolicyIndex(), principal);
        }

        return builder;
    }

    /// <summary>
    /// Enables gRPC API key authentication using a pre-hashed 64-character SHA-256 hexadecimal
    /// <see cref="ParameterResource"/>, supporting both Run and Publish modes.
    /// </summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="keySha256">The parameter supplying the pre-hashed 64-character hexadecimal SHA-256 digest.</param>
    /// <param name="principal">The logical principal identifier assigned when this key authenticates.</param>
    /// <param name="allowAllOperations">When <see langword="true"/>, attaches an allow-all wildcard ACL policy for <paramref name="principal"/>.</param>
    /// <returns>The updated <see cref="IResourceBuilder{ServiceBrokerResource}"/>.</returns>
    public static IResourceBuilder<ServiceBrokerResource> WithApiKeyHash(
        this IResourceBuilder<ServiceBrokerResource> builder,
        IResourceBuilder<ParameterResource> keySha256,
        string principal = DefaultApiKeyPrincipal,
        bool allowAllOperations = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(keySha256);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal);

        ServiceBrokerApiKeyConfigurationState state = GetOrAddApiKeyState(builder.Resource);
        int keyIndex = state.AllocateApiKeyIndex();
        string keyPrefix = $"ServiceBroker__Security__Grpc__ApiKeys__{keyIndex}__";

        builder
            .WithEnvironment(GrpcSecurityModeEnvVar, "ApiKey")
            .WithEnvironment($"{keyPrefix}Principal", principal)
            .WithEnvironment($"{keyPrefix}Enabled", "true")
            .WithEnvironment(async context =>
            {
                if (context.ExecutionContext.IsPublishMode)
                {
                    context.EnvironmentVariables[$"{keyPrefix}KeySha256"] = keySha256.Resource;
                    return;
                }

                string? hex = await keySha256.Resource.GetValueAsync(context.CancellationToken);
                if (hex is null || !ServiceBrokerApiKeyHasher.IsValidSha256Hex(hex))
                {
                    throw new InvalidOperationException(
                        $"API key hash parameter '{keySha256.Resource.Name}' must be a valid 64-character hexadecimal SHA-256 digest.");
                }

                context.EnvironmentVariables[$"{keyPrefix}KeySha256"] = hex.ToLowerInvariant();
            });

        if (allowAllOperations)
        {
            ApplyWildcardPolicy(builder, state.AllocatePolicyIndex(), principal);
        }

        return builder;
    }

    private static void ValidatePort(int? port, string paramName)
    {
        if (port.HasValue && (port.Value < MinPort || port.Value > MaxPort))
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                port.Value,
                $"Port must be between {MinPort} and {MaxPort}.");
        }
    }

    private static ServiceBrokerApiKeyConfigurationState GetOrAddApiKeyState(ServiceBrokerResource resource)
    {
        if (resource.TryGetLastAnnotation(out ServiceBrokerApiKeyConfigurationState? existing))
        {
            return existing;
        }

        ServiceBrokerApiKeyConfigurationState created = new();
        resource.Annotations.Add(created);
        return created;
    }

    private static void ApplyWildcardPolicy(
        IResourceBuilder<ServiceBrokerResource> builder,
        int policyIndex,
        string principal)
    {
        string prefix = $"ServiceBroker__Security__Grpc__Policies__{policyIndex}__";
        builder
            .WithEnvironment($"{prefix}Principal", principal)
            .WithEnvironment($"{prefix}AllowSend__0", "*")
            .WithEnvironment($"{prefix}AllowPublish__0", "*")
            .WithEnvironment($"{prefix}AllowConsume__0", "*")
            .WithEnvironment($"{prefix}AllowRequest__0", "*")
            .WithEnvironment($"{prefix}AllowRegisterEndpoint__0", "*")
            .WithEnvironment($"{prefix}AllowScheduleSend__0", "*")
            .WithEnvironment($"{prefix}AllowSchedulePublish__0", "*")
            .WithEnvironment($"{prefix}AllowCancelSchedule", "true")
            .WithEnvironment($"{prefix}AllowManageRecurringSchedules__0", "*");
    }
}
