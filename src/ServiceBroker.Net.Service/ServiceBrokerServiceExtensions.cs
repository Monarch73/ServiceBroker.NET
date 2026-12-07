using Grpc.AspNetCore.Server;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service;

/// <summary>
/// Dependency injection and ASP.NET Core endpoint registration helpers for <c>ServiceBroker.Net.Service</c>.
/// </summary>
public static class ServiceBrokerServiceExtensions
{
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

        services.AddOptions<ManagementOptions>().ValidateOnStart();

        services.AddGrpc();
        services.AddOptions<GrpcServiceOptions>()
            .Configure<IOptions<SqlServerTransportOptions>>((grpc, transportOptions) =>
            {
                SqlServerTransportOptions opts = transportOptions.Value;
                int maxGrpcMessageSize = Math.Max(opts.MaxMessageSizeBytes, opts.MaxBatchPayloadBytes) + (256 * 1024);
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
        services.AddSingleton<TopologyProvisioner>();
        services.AddSingleton<ServiceBrokerSystemMessageHandler>();
        services.AddSingleton<DialogPoolManager>(sp => new DialogPoolManager(
            sp.GetRequiredService<ISqlConnectionFactory>(),
            sp.GetRequiredService<IServiceBrokerTransport>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value,
            sp.GetService<ILogger<DialogPoolManager>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<SubscriptionRegistry>(sp => new SubscriptionRegistry(
            sp.GetRequiredService<ISqlConnectionFactory>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value,
            sp.GetService<TimeProvider>()));
        services.AddSingleton<MulticastPublishEndpoint>(sp => new MulticastPublishEndpoint(
            sp.GetRequiredService<ISqlConnectionFactory>(),
            sp.GetRequiredService<IServiceBrokerTransport>(),
            sp.GetRequiredService<SubscriptionRegistry>(),
            sp.GetRequiredService<DialogPoolManager>(),
            sp.GetRequiredService<IOptions<SqlServerTransportOptions>>().Value,
            sp.GetService<ILogger<MulticastPublishEndpoint>>()));
        services.AddSingleton<BrokerEngine>();
        services.AddSingleton<DeadLetterRouter>(sp => new DeadLetterRouter(
            sp.GetRequiredService<ISqlConnectionFactory>(),
            sp.GetRequiredService<IServiceBrokerTransport>(),
            sp.GetService<ILogger<DeadLetterRouter>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<DelayedRetryScheduler>(sp => new DelayedRetryScheduler(
            sp.GetRequiredService<IServiceBrokerTransport>(),
            sp.GetRequiredService<IMessageSerializer>(),
            sp.GetService<ILogger<DelayedRetryScheduler>>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<PoisonMessageGuard>();
        services.AddSingleton<EndpointReceiveCoordinator>();
        services.AddSingleton<ReplyEndpointManager>();
        services.AddSingleton<DelayedRetryWorker>();
        services.AddSingleton<ServiceBrokerManagementService>();
        services.AddHostedService<InitiatorBusCleanerWorker>();
        services.AddHostedService(sp => sp.GetRequiredService<DelayedRetryWorker>());
        services.AddHostedService(sp => sp.GetRequiredService<ReplyEndpointManager>());

        return services;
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
