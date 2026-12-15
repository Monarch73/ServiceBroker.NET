using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client;

/// <summary>
/// Dependency injection registration extensions for <c>ServiceBroker.Net.Client</c> (<c>FR-016</c>, <c>SPEC-06</c>).
/// </summary>
public static class ServiceBrokerClientServiceCollectionExtensions
{
    /// <summary>
    /// Registers <c>ServiceBroker.Net.Client</c> gRPC transport, consumers, middleware filters, and hosted stream workers.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Configuration callback for <see cref="IServiceBrokerClientConfigurator"/>.</param>
    /// <returns>The updated <see cref="IServiceCollection"/>.</returns>
    public static IServiceCollection AddServiceBrokerClient(
        this IServiceCollection services,
        Action<IServiceBrokerClientConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var configurator = new ServiceBrokerClientConfigurator();
        configure(configurator);

        // Resolve formatters early so startup validation & duplicate URN checks fail fast (SPEC-03 Section 7.2)
        IMessageTypeNameFormatter messageTypeFormatter = configurator.CustomMessageTypeNameFormatterType is not null
            ? (IMessageTypeNameFormatter)Activator.CreateInstance(configurator.CustomMessageTypeNameFormatterType)!
            : new DefaultMessageTypeNameFormatter();

        IEndpointNameFormatter endpointNameFormatter = configurator.CustomEndpointNameFormatterType is not null
            ? (IEndpointNameFormatter)Activator.CreateInstance(configurator.CustomEndpointNameFormatterType)!
            : new KebabCaseEndpointNameFormatter();

        var registry = new MessageTypeRegistry(messageTypeFormatter);
        ClientConfigurationSnapshot snapshot = configurator.BuildSnapshot(registry, endpointNameFormatter);

        services.AddSingleton(messageTypeFormatter);
        services.AddSingleton(endpointNameFormatter);
        services.AddSingleton(registry);
        services.AddSingleton(snapshot);
        services.AddSingleton(snapshot.Options);
        services.TryAddSingleton<IOptions<ServiceBrokerClientOptions>>(_ => Options.Create(snapshot.Options));

        if (configurator.CustomSerializerType is not null)
        {
            services.AddSingleton(typeof(IMessageSerializer), configurator.CustomSerializerType);
        }
        else
        {
            services.TryAddSingleton<IMessageSerializer>(_ => new SystemTextJsonMessageSerializer(
                configureOptions: jsonOpts =>
                {
                    foreach (Action<System.Text.Json.JsonSerializerOptions> cb in configurator.JsonCallbacks)
                    {
                        cb(jsonOpts);
                    }
                },
                maxMessageSizeBytes: snapshot.Options.MaxMessageSizeBytes));
        }

        foreach (Type upcasterType in configurator.UpcasterTypes)
        {
            services.AddSingleton(typeof(IMessageUpcaster), upcasterType);
        }

        services.AddSingleton<MessageUpcasterPipeline>();

        foreach (Type consumerType in configurator.RegisteredConsumerTypes)
        {
            services.TryAddScoped(consumerType);
        }

        foreach (Type filterType in configurator.GetAllFilterTypes())
        {
            services.TryAddScoped(filterType);
        }

        services.TryAddSingleton<IBrokerGrpcTransport>(sp => new GrpcBrokerTransport(
            sp.GetRequiredService<ServiceBrokerClientOptions>(),
            sp.GetService<TimeProvider>()));
        services.AddScoped<ConsumeContextAccessor>();
        services.TryAddSingleton<OutgoingMessagePipeline>();
        services.TryAddSingleton<RequestClientFactory>();
        services.TryAddSingleton<IScopedClientDispatcher, OutgoingMessageDispatcher>();
        services.AddSingleton<IBus, ClientBus>();
        services.AddScoped<ISendEndpointProvider, ScopedSendEndpointProvider>();
        services.AddScoped<IPublishEndpoint, ScopedPublishEndpoint>();
        services.AddScoped(typeof(IRequestClient<>), typeof(ScopedRequestClient<>));
        services.AddSingleton<MessageDispatcher>();
        services.TryAddSingleton<EndpointStreamStateTracker>();
        services.TryAddSingleton<IEndpointStreamStateProvider>(static sp => sp.GetRequiredService<EndpointStreamStateTracker>());
        services.AddHostedService<ServiceBrokerClientHostedService>();

        return services;
    }
}
