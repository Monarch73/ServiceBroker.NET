using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;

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

        var configurator = new ServiceBrokerClientConfigurator(services);
        configure(configurator);

        // Resolve formatters early so startup validation & duplicate URN checks fail fast (SPEC-03 Section 7.2)
        IMessageTypeNameFormatter messageTypeFormatter = CreateFormatter<IMessageTypeNameFormatter>(
            configurator.CustomMessageTypeNameFormatterType,
            static () => new DefaultMessageTypeNameFormatter());

        IEndpointNameFormatter endpointNameFormatter = CreateFormatter<IEndpointNameFormatter>(
            configurator.CustomEndpointNameFormatterType,
            static () => new KebabCaseEndpointNameFormatter());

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

        IEnumerable<Type> allFilterTypes = snapshot.GlobalConsumeFilterTypes
            .Concat(snapshot.GlobalSendFilterTypes)
            .Concat(snapshot.GlobalPublishFilterTypes)
            .Concat(snapshot.Endpoints.SelectMany(static e => e.EndpointConsumeFilterTypes))
            .Distinct();

        foreach (Type filterType in allFilterTypes)
        {
            services.TryAddScoped(filterType);
        }

        if (configurator.CustomCredentialsProviderType is { } providerType)
        {
            services.TryAddSingleton(typeof(IClientCredentialsProvider), providerType);
        }

        services.TryAddSingleton<IBrokerGrpcTransport>(sp =>
        {
            ServiceBrokerClientOptions clientOptions = sp.GetRequiredService<ServiceBrokerClientOptions>();
            return new GrpcBrokerTransport(
                clientOptions,
                sp.GetService<TimeProvider>(),
                sp.GetService<IClientCredentialsProvider>() ?? clientOptions.CredentialsProvider);
        });
        services.AddScoped<ConsumeContextAccessor>();
        services.AddScoped<IBrokerConsumeOutgoingScope>(static sp => sp.GetRequiredService<ConsumeContextAccessor>());
        services.TryAddSingleton<BrokerObserverRegistry>();
        services.TryAddSingleton(static sp => new BrokerObserverHub(
            sp,
            sp.GetRequiredService<BrokerObserverRegistry>(),
            sp.GetService<ILogger<BrokerObserverHub>>() ?? NullLogger<BrokerObserverHub>.Instance));
        services.TryAddSingleton(static sp => new OutgoingMessagePipeline(
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<ClientConfigurationSnapshot>(),
            sp.GetRequiredService<MessageTypeRegistry>(),
            sp.GetRequiredService<IMessageSerializer>(),
            sp.GetService<TimeProvider>(),
            sp.GetService<BrokerObserverHub>()));
        services.TryAddSingleton<IBrokerEnvelopePreparer>(static sp => new BrokerEnvelopePreparer(
            sp.GetRequiredService<OutgoingMessagePipeline>(),
            sp.GetService<TimeProvider>()));
        services.TryAddSingleton<IRawBrokerTransportDispatcher, RawBrokerTransportDispatcher>();
        services.TryAddSingleton<RequestClientFactory>();
        services.TryAddSingleton<IScopedClientDispatcher>(static sp => new OutgoingMessageDispatcher(
            sp.GetRequiredService<IBrokerGrpcTransport>(),
            sp.GetRequiredService<OutgoingMessagePipeline>(),
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IBus, ClientBus>();
        services.AddScoped<ISendEndpointProvider, ScopedSendEndpointProvider>();
        services.AddScoped<IPublishEndpoint, ScopedPublishEndpoint>();
        services.AddScoped<IMessageScheduler, ScopedMessageScheduler>();
        services.TryAddSingleton<IRecurringMessageScheduler, RecurringMessageScheduler>();
        services.AddScoped(typeof(IRequestClient<>), typeof(ScopedRequestClient<>));
        services.TryAddSingleton(static sp => new EndpointResilienceRegistry(
            sp.GetRequiredService<ClientConfigurationSnapshot>(),
            sp.GetService<TimeProvider>() ?? TimeProvider.System,
            sp.GetRequiredService<ILoggerFactory>()));
        services.TryAddSingleton(static sp => new FaultEventFactory(
            sp.GetRequiredService<ClientConfigurationSnapshot>(),
            sp.GetRequiredService<MessageTypeRegistry>(),
            sp.GetRequiredService<IMessageSerializer>(),
            sp.GetService<ILogger<FaultEventFactory>>() ?? NullLogger<FaultEventFactory>.Instance,
            sp.GetService<TimeProvider>(),
            sp.GetService<BrokerObserverHub>()));
        services.AddSingleton(static sp => new MessageDispatcher(
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<ClientConfigurationSnapshot>(),
            sp.GetRequiredService<MessageTypeRegistry>(),
            sp.GetRequiredService<IMessageSerializer>(),
            sp.GetRequiredService<MessageUpcasterPipeline>(),
            sp.GetRequiredService<ILogger<MessageDispatcher>>(),
            sp.GetService<TimeProvider>(),
            sp.GetRequiredService<OutgoingMessagePipeline>(),
            sp.GetRequiredService<EndpointResilienceRegistry>(),
            sp.GetService<BrokerObserverHub>(),
            sp.GetService<FaultEventFactory>()));
        services.TryAddSingleton(static sp => new DeliveryLeaseHeartbeater(sp.GetService<TimeProvider>() ?? TimeProvider.System));
        services.TryAddSingleton(static sp => new DeliveryExecutionCoordinator(
            sp.GetRequiredService<MessageDispatcher>(),
            sp.GetRequiredService<DeliveryLeaseHeartbeater>(),
            sp.GetRequiredService<ClientConfigurationSnapshot>().Options.DeliveryLeaseHeartbeatInterval,
            sp.GetRequiredService<ILogger<DeliveryExecutionCoordinator>>(),
            sp.GetRequiredService<EndpointResilienceRegistry>()));
        services.TryAddSingleton<EndpointStreamStateTracker>();
        services.TryAddSingleton<IEndpointStreamStateProvider>(static sp => sp.GetRequiredService<EndpointStreamStateTracker>());
        services.AddHostedService(static sp => new ServiceBrokerClientHostedService(
            sp.GetRequiredService<ClientConfigurationSnapshot>(),
            sp.GetRequiredService<IBrokerGrpcTransport>(),
            sp.GetRequiredService<DeliveryExecutionCoordinator>(),
            sp.GetRequiredService<EndpointStreamStateTracker>(),
            sp.GetRequiredService<ILoggerFactory>(),
            sp.GetService<TimeProvider>(),
            sp.GetService<EndpointResilienceRegistry>(),
            sp.GetService<IBus>(),
            sp.GetService<BrokerObserverHub>(),
            sp.GetRequiredService<IRecurringMessageScheduler>()));

        foreach (Action<IServiceCollection> callback in configurator.PostRegistrationCallbacks)
        {
            callback(services);
        }

        return services;
    }

    private static TInterface CreateFormatter<TInterface>(Type? customType, Func<TInterface> defaultFactory)
        where TInterface : class
    {
        if (customType is null)
        {
            return defaultFactory();
        }

        object? instance;
        try
        {
            instance = Activator.CreateInstance(customType);
        }
        catch (TargetInvocationException ex)
        {
            Exception inner = ex.InnerException ?? ex;
            throw new ServiceBrokerConfigurationException(
                $"Failed to instantiate custom {typeof(TInterface).Name} '{customType.FullName}': {inner.Message}",
                inner);
        }
        catch (MemberAccessException ex)
        {
            // Covers MissingMethodException, MethodAccessException, and MemberAccessException.
            throw new ServiceBrokerConfigurationException(
                $"Failed to instantiate custom {typeof(TInterface).Name} '{customType.FullName}'. Ensure it is a non-abstract type with a public parameterless constructor.",
                ex);
        }

        if (instance is not TInterface formatter)
        {
            throw new ServiceBrokerConfigurationException(
                $"Custom formatter type '{customType.FullName}' does not implement '{typeof(TInterface).FullName}'.");
        }

        return formatter;
    }
}
