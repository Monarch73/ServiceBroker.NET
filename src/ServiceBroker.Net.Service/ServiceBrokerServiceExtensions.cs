using Grpc.AspNetCore.Server;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service;

/// <summary>
/// Dependency injection and ASP.NET Core endpoint registration helpers for <c>ServiceBroker.Net.Service</c>.
/// </summary>
public static class ServiceBrokerServiceExtensions
{
    private const string GrpcServicePathPrefix = "/servicebroker.v1.BrokerService";

    /// <summary>
    /// Registers the SQL Server Service Broker engine, gRPC broker server, management service, and background cleaner services.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Configuration callback for <see cref="SqlServerTransportOptions"/>.</param>
    /// <param name="configureManagement">Optional configuration callback for <see cref="ManagementOptions"/>.</param>
    /// <returns>The updated <see cref="IServiceCollection"/>.</returns>
    public static IServiceCollection AddServiceBrokerService(
        this IServiceCollection services,
        Action<SqlServerTransportOptions> configure,
        Action<ManagementOptions>? configureManagement = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddOptions<SqlServerTransportOptions>()
            .Configure(configure);
        services.AddSingleton<IValidateOptions<SqlServerTransportOptions>, SqlServerTransportOptionsValidator>();
        services.AddOptions<SqlServerTransportOptions>().ValidateOnStart();

        services.AddOptions<ManagementOptions>();
        if (configureManagement is not null)
        {
            services.Configure(configureManagement);
        }

        services.AddSingleton<IValidateOptions<ManagementOptions>, ManagementOptionsValidator>();
        services.AddOptions<ManagementOptions>().ValidateOnStart();

        services.AddGrpc();
        services.AddOptions<GrpcServiceOptions>()
            .Configure<IOptions<SqlServerTransportOptions>>((grpc, transportOptions) =>
            {
                SqlServerTransportOptions opts = transportOptions.Value;
                int maxGrpcMessageSize = Math.Max(opts.MaxMessageSizeBytes, opts.MaxBatchPayloadBytes)
                    + ServiceBrokerServiceDefaults.GrpcFramingOverheadBytes;
                grpc.MaxReceiveMessageSize = maxGrpcMessageSize;
                grpc.MaxSendMessageSize = maxGrpcMessageSize;
            });

        services.AddSingleton<ISqlConnectionFactory>(sp =>
        {
            SqlServerTransportOptions opts = sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value;
            return new SqlConnectionFactory(opts.ConnectionString);
        });

        services.AddSingleton<IMessageSerializer>(sp =>
        {
            SqlServerTransportOptions opts = sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value;
            return new SystemTextJsonMessageSerializer(maxMessageSizeBytes: opts.MaxMessageSizeBytes);
        });

        services.AddSingleton<IServiceBrokerTransport, SqlServiceBrokerTransport>();
        services.AddSingleton<IBrokerTransactionFactory, SqlBrokerTransactionFactory>();
        services.AddSingleton<IDialogPoolStore, SqlDialogPoolStore>();
        services.AddSingleton<ISubscriptionStore, SqlSubscriptionStore>();
        services.AddSingleton<IDelayedRetryStore, SqlDelayedRetryStore>();
        services.AddSingleton<IDynamicReplyTopologyStore, SqlDynamicReplyTopologyStore>();
        services.AddSingleton<IDeadLetterQueueStore, SqlDeadLetterQueueStore>();
        services.AddSingleton<IDialogMaintenanceStore, SqlDialogMaintenanceStore>();
        services.AddSingleton<IBrokerCatalogStore, SqlBrokerCatalogStore>();
        services.AddSingleton<TopologyProvisioner>();
        services.AddSingleton<ServiceBrokerSystemMessageHandler>();
        services.AddSingleton<DialogPoolManager>(sp => new DialogPoolManager(
            sp.GetRequiredService<IDialogPoolStore>(),
            sp.GetRequiredService<IBrokerTransactionFactory>(),
            sp.GetRequiredService<IServiceBrokerTransport>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value,
            sp.GetService<ILogger<DialogPoolManager>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IDialogPool>(sp => sp.GetRequiredService<DialogPoolManager>());
        services.AddSingleton<SubscriptionRegistry>(sp => new SubscriptionRegistry(
            sp.GetRequiredService<ISubscriptionStore>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value,
            sp.GetService<TimeProvider>()));
        services.AddSingleton<ISubscriptionRegistry>(sp => sp.GetRequiredService<SubscriptionRegistry>());
        services.AddSingleton<MulticastPublishEndpoint>(sp => new MulticastPublishEndpoint(
            sp.GetRequiredService<IDialogPoolStore>(),
            sp.GetRequiredService<IServiceBrokerTransport>(),
            sp.GetRequiredService<ISubscriptionRegistry>(),
            sp.GetRequiredService<IDialogPool>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value,
            sp.GetService<ILogger<MulticastPublishEndpoint>>()));
        services.AddSingleton<BrokerEngine>();
        services.AddSingleton<ITopologyStateProvider>(sp => sp.GetRequiredService<BrokerEngine>());
        services.AddSingleton<IBrokerMessageDispatcher>(sp => sp.GetRequiredService<BrokerEngine>());
        services.AddSingleton<DeadLetterRouter>(sp => new DeadLetterRouter(
            sp.GetRequiredService<IDialogPool>(),
            sp.GetService<ILogger<DeadLetterRouter>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<DelayedRetryScheduler>(sp => new DelayedRetryScheduler(
            sp.GetRequiredService<IDelayedRetryStore>(),
            sp.GetRequiredService<IServiceBrokerTransport>(),
            sp.GetRequiredService<IMessageSerializer>(),
            sp.GetService<ILogger<DelayedRetryScheduler>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<PoisonMessageGuard>();
        services.AddSingleton<EndpointReceiveCoordinator>();
        services.AddSingleton<ReplyEndpointManager>();
        services.AddSingleton<IRequestCoordinator>(sp => sp.GetRequiredService<ReplyEndpointManager>());
        services.AddSingleton<DelayedRetryWorker>();
        services.AddSingleton<PipelineDiagnosticsService>();
        services.AddSingleton<TopologyManagementService>();
        services.AddSingleton<DeadLetterManagementService>();
        services.AddSingleton<SubscriptionManagementService>();
        services.AddSingleton<DialogMaintenanceService>();
        services.AddHostedService<InitiatorBusCleanerWorker>();
        services.AddHostedService(sp => sp.GetRequiredService<DelayedRetryWorker>());
        services.AddHostedService(sp => sp.GetRequiredService<ReplyEndpointManager>());

        return services;
    }

    /// <summary>
    /// Enforces strict listener-port isolation between the HTTP control plane (<paramref name="httpPort"/>)
    /// and the gRPC data plane (<paramref name="grpcPort"/>) (<c>SPEC-10</c> §3, <c>ADR-012</c>, <c>NFR-021</c>).
    /// </summary>
    /// <param name="app">The application pipeline builder.</param>
    /// <param name="httpPort">The HTTP control-plane port serving WebUI, Management API, OpenAPI, and health checks.</param>
    /// <param name="grpcPort">The gRPC data-plane port serving <c>servicebroker.v1.BrokerService</c>.</param>
    /// <returns>The updated <see cref="IApplicationBuilder"/>.</returns>
    public static IApplicationBuilder UseServiceBrokerPortIsolation(
        this IApplicationBuilder app,
        int httpPort,
        int grpcPort)
    {
        ArgumentNullException.ThrowIfNull(app);
        if (httpPort == grpcPort)
        {
            return app;
        }

        return app.Use(async (context, next) =>
        {
            int localPort = context.Connection.LocalPort;
            if (localPort <= 0)
            {
                await next(context).ConfigureAwait(false);
                return;
            }

            bool isGrpcRequest =
                context.Request.Path.StartsWithSegments(GrpcServicePathPrefix, StringComparison.OrdinalIgnoreCase)
                || context.GetEndpoint()?.Metadata.GetMetadata<GrpcMethodMetadata>() is not null;

            if ((localPort == grpcPort && !isGrpcRequest) || (localPort == httpPort && isGrpcRequest))
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                return;
            }

            await next(context).ConfigureAwait(false);
        });
    }

    /// <summary>
    /// Maps the <c>servicebroker.v1.BrokerService</c> gRPC endpoint onto the ASP.NET Core pipeline.
    /// </summary>
    /// <param name="endpoints">The endpoint route builder.</param>
    /// <returns>The mapped gRPC endpoint convention builder.</returns>
    public static GrpcServiceEndpointConventionBuilder MapServiceBrokerGrpc(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        return endpoints.MapGrpcService<BrokerGrpcService>();
    }
}
