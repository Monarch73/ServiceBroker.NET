using Grpc.AspNetCore.Server;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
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
    /// <param name="configureSecurity">Optional configuration callback for <see cref="BrokerSecurityOptions"/>.</param>
    /// <returns>The updated <see cref="IServiceCollection"/>.</returns>
    public static IServiceCollection AddServiceBrokerService(
        this IServiceCollection services,
        Action<SqlServerTransportOptions> configure,
        Action<ManagementOptions>? configureManagement = null,
        Action<BrokerSecurityOptions>? configureSecurity = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddOptions<SqlServerTransportOptions>()
            .Configure(configure)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<SqlServerTransportOptions>, SqlServerTransportOptionsValidator>();

        OptionsBuilder<ManagementOptions> managementOptions = services.AddOptions<ManagementOptions>();
        if (configureManagement is not null)
        {
            managementOptions.Configure(configureManagement);
        }

        managementOptions.ValidateOnStart();
        services.AddSingleton<IValidateOptions<ManagementOptions>, ManagementOptionsValidator>();

        OptionsBuilder<BrokerSecurityOptions> securityOptionsBuilder = services.AddOptions<BrokerSecurityOptions>();
        var previewSecurity = new BrokerSecurityOptions();
        if (configureSecurity is not null)
        {
            configureSecurity(previewSecurity);
            securityOptionsBuilder.Configure(configureSecurity);
        }

        securityOptionsBuilder.ValidateOnStart();
        services.AddSingleton<IValidateOptions<BrokerSecurityOptions>, BrokerSecurityOptionsValidator>();
        services.AddServiceBrokerGrpcSecurity(previewSecurity.Grpc.Mode);
        services.AddServiceBrokerManagementSecurity(previewSecurity.Management.Mode);
        services.AddSingleton<BrokerAuthorizationInterceptor>();

        services.AddGrpc();
        services.AddOptions<GrpcServiceOptions>()
            .Configure<IOptions<SqlServerTransportOptions>>((grpc, transportOptions) =>
            {
                SqlServerTransportOptions opts = transportOptions.Value;
                int maxGrpcMessageSize = Math.Max(opts.MaxMessageSizeBytes, opts.MaxBatchPayloadBytes)
                    + ServiceBrokerServiceDefaults.GrpcFramingOverheadBytes;
                grpc.MaxReceiveMessageSize = maxGrpcMessageSize;
                grpc.MaxSendMessageSize = maxGrpcMessageSize;
                grpc.Interceptors.Add<BrokerAuthorizationInterceptor>();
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
        services.AddSingleton<ITSqlDialogPoolStore, SqlTSqlDialogPoolStore>();
        services.AddSingleton<ISubscriptionStore, SqlSubscriptionStore>();
        services.AddSingleton<ITemporaryEndpointStore, SqlTemporaryEndpointStore>();
        services.AddSingleton<IDelayedRetryStore, SqlDelayedRetryStore>();
        services.AddSingleton<IScheduledMessageStore, SqlScheduledMessageStore>();
        services.AddSingleton<IRecurringScheduleStore, SqlRecurringScheduleStore>();
        services.AddSingleton<IDynamicReplyTopologyStore, SqlDynamicReplyTopologyStore>();
        services.AddSingleton<IDeadLetterQueueStore, SqlDeadLetterQueueStore>();
        services.AddSingleton<IDialogMaintenanceStore, SqlDialogMaintenanceStore>();
        services.AddSingleton<IBrokerCatalogStore, SqlBrokerCatalogStore>();
        services.AddSingleton<QueuePoisonHandlingReconciler>(sp => new QueuePoisonHandlingReconciler(
            sp.GetRequiredService<ISqlConnectionFactory>(),
            sp.GetRequiredService<ILogger<QueuePoisonHandlingReconciler>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<TopologyProvisioner>(sp => new TopologyProvisioner(
            sp.GetRequiredService<ISqlConnectionFactory>(),
            sp.GetRequiredService<QueuePoisonHandlingReconciler>(),
            sp.GetService<ILogger<TopologyProvisioner>>()));
        services.AddSingleton<QueuePoisonHandlingReconcilerWorker>(sp => new QueuePoisonHandlingReconcilerWorker(
            sp.GetRequiredService<ITopologyStateProvider>(),
            sp.GetRequiredService<QueuePoisonHandlingReconciler>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>(),
            sp.GetRequiredService<ILogger<QueuePoisonHandlingReconcilerWorker>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<ServiceBrokerSystemMessageHandler>();
        services.AddSingleton<EndpointRoutingResolver>();
        services.AddSingleton<DialogPoolManager>();
        services.AddSingleton<IDialogPool>(sp => sp.GetRequiredService<DialogPoolManager>());
        services.AddSingleton<SubscriptionRegistry>();
        services.AddSingleton<ISubscriptionRegistry>(sp => sp.GetRequiredService<SubscriptionRegistry>());
        services.AddSingleton<MulticastPublishEndpoint>();
        services.AddSingleton<BrokerEngine>();
        services.AddSingleton<ITopologyStateProvider>(sp => sp.GetRequiredService<BrokerEngine>());
        services.AddSingleton<IBrokerMessageDispatcher>(sp => sp.GetRequiredService<BrokerEngine>());
        services.AddSingleton<DeadLetterRouter>();
        services.AddSingleton<DelayedRetryScheduler>();
        services.AddSingleton<IScheduledMessageService, ScheduledMessageService>();
        services.AddSingleton<IRecurringScheduleService, RecurringScheduleService>();
        services.AddSingleton<PoisonMessageGuard>();
        services.AddSingleton<ReceivePipelineState>();
        services.AddSingleton<IReceiveEndpointDiagnostics>(sp => sp.GetRequiredService<ReceivePipelineState>());
        services.AddSingleton<MessageSettlementProcessor>();
        services.AddSingleton<EndpointReceiveWorker>();
        services.AddSingleton<EndpointReceiveCoordinator>();
        services.AddSingleton<IEndpointReceiveCoordinator>(sp => sp.GetRequiredService<EndpointReceiveCoordinator>());
        services.AddSingleton<PendingRequestRegistry>();
        services.AddSingleton<ReplyReceiveWorker>();
        services.AddSingleton<ReplyEndpointManager>();
        services.AddSingleton<IReplyEndpointHost>(sp => sp.GetRequiredService<ReplyEndpointManager>());
        services.AddSingleton<RequestReplyCoordinator>();
        services.AddSingleton<IRequestCoordinator>(sp => sp.GetRequiredService<RequestReplyCoordinator>());
        services.AddSingleton<DelayedRetryWorker>();
        services.AddSingleton<ScheduledMessageWorker>();
        services.AddSingleton<TemporaryEndpointManager>();
        services.AddSingleton<ITemporaryEndpointManager>(sp => sp.GetRequiredService<TemporaryEndpointManager>());
        services.AddSingleton<TemporaryEndpointReaperWorker>(sp => new TemporaryEndpointReaperWorker(
            sp.GetRequiredService<ITemporaryEndpointManager>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>(),
            sp.GetRequiredService<ILogger<TemporaryEndpointReaperWorker>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<PipelineDiagnosticsService>();
        services.AddSingleton<TopologyManagementService>();
        services.AddSingleton<DeadLetterManagementService>();
        services.AddSingleton<ScheduledMessageManagementService>();
        services.AddSingleton<RecurringScheduleManagementService>();
        services.AddSingleton<SubscriptionManagementService>();
        services.AddSingleton<DialogMaintenanceService>();
        services.AddHostedService<InitiatorBusCleanerWorker>();
        services.AddHostedService<TSqlInitiatorCleanerWorker>();
        services.AddHostedService(sp => sp.GetRequiredService<DelayedRetryWorker>());
        services.AddHostedService(sp => sp.GetRequiredService<ScheduledMessageWorker>());
        services.AddHostedService(sp => sp.GetRequiredService<TemporaryEndpointReaperWorker>());
        services.AddHostedService(sp => sp.GetRequiredService<QueuePoisonHandlingReconcilerWorker>());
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
