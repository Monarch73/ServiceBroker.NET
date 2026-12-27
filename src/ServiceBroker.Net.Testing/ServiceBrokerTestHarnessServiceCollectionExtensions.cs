using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas.Persistence;
using ServiceBroker.Net.Testing.Observation;
using ServiceBroker.Net.Testing.Runtime;
using ServiceBroker.Net.Testing.Transport;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Dependency injection registration extensions for the zero-Docker in-memory <c>ServiceBroker.Net.Testing</c> harness.
/// </summary>
public static class ServiceBrokerTestHarnessServiceCollectionExtensions
{
    private const string DefaultApplicationName = "test-harness";
    private static readonly Uri InMemoryServiceUri = new("http://in-memory.local:5001");

    /// <summary>
    /// Registers <see cref="ITestHarness"/> and replaces the gRPC broker transport with an in-memory broker.
    /// Supports both standalone test setup and overriding an existing <c>AddServiceBrokerClient(...)</c> registration.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Optional client configuration callback when registering standalone.</param>
    /// <param name="configureHarness">Optional test harness options callback.</param>
    /// <returns>The updated <see cref="IServiceCollection"/>.</returns>
    public static IServiceCollection AddServiceBrokerTestHarness(
        this IServiceCollection services,
        Action<IServiceBrokerClientConfigurator>? configure = null,
        Action<TestHarnessOptions>? configureHarness = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = new TestHarnessOptions();
        configureHarness?.Invoke(options);
        ValidateOptions(options);

        ConfigureClientServices(services, configure);
        RegisterHarnessTimeAndLogging(services, options);
        RegisterProbeLists(services);
        RegisterTransportAndHarness(services);

        return services;
    }

    private static void ValidateOptions(TestHarnessOptions options)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.TestTimeout, TimeSpan.Zero, nameof(options.TestTimeout));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.TestInactivityTimeout, TimeSpan.Zero, nameof(options.TestInactivityTimeout));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.DeliveryLeaseDuration, TimeSpan.Zero, nameof(options.DeliveryLeaseDuration));
        ArgumentOutOfRangeException.ThrowIfLessThan(options.DefaultPoisonRollbackThreshold, 1, nameof(options.DefaultPoisonRollbackThreshold));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.RecurringMisfireGracePeriod, TimeSpan.Zero, nameof(options.RecurringMisfireGracePeriod));
    }

    private static void ConfigureClientServices(
        IServiceCollection services,
        Action<IServiceBrokerClientConfigurator>? configure)
    {
        bool hasExistingClient = services.Any(static d => d.ServiceType == typeof(ClientConfigurationSnapshot));
        if (hasExistingClient)
        {
            if (configure is not null)
            {
                throw new InvalidOperationException(
                    "AddServiceBrokerClient has already been registered on this service collection. Call AddServiceBrokerTestHarness() without a client configure callback to override the transport.");
            }

            EnsureObserverFilterForExistingClient(services);
            return;
        }

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = InMemoryServiceUri;
                opt.ApplicationName = DefaultApplicationName;
            });

            // Register HarnessConsumeObserverFilter FIRST so it wraps any user-configured global filters.
            cfg.AddConsumeFilter<HarnessConsumeObserverFilter>();
            configure?.Invoke(cfg);
        });
    }

    private static void RegisterHarnessTimeAndLogging(IServiceCollection services, TestHarnessOptions options)
    {
        if (options.TimeProvider is not null)
        {
            services.RemoveAll<TimeProvider>();
            services.AddSingleton(options.TimeProvider);
        }

        services.RemoveAll<TestHarnessOptions>();
        services.AddSingleton(options);

        services.TryAddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.TryAddSingleton(typeof(ILogger<>), typeof(Logger<>));
    }

    private static void RegisterProbeLists(IServiceCollection services)
    {
        services.TryAddSingleton<SentMessageList>();
        services.TryAddSingleton<ISentMessageList>(static sp => sp.GetRequiredService<SentMessageList>());
        services.TryAddSingleton<PublishedMessageList>();
        services.TryAddSingleton<IPublishedMessageList>(static sp => sp.GetRequiredService<PublishedMessageList>());
        services.TryAddSingleton<ScheduledMessageList>();
        services.TryAddSingleton<IScheduledMessageList>(static sp => sp.GetRequiredService<ScheduledMessageList>());
        services.TryAddSingleton<ConsumedMessageList>();
        services.TryAddSingleton<IConsumedMessageList>(static sp => sp.GetRequiredService<ConsumedMessageList>());
        services.TryAddSingleton<FaultedMessageList>();
        services.TryAddSingleton<IFaultedMessageList>(static sp => sp.GetRequiredService<FaultedMessageList>());
        services.TryAddSingleton<DeadLetteredMessageList>();
        services.TryAddSingleton<IDeadLetteredMessageList>(static sp => sp.GetRequiredService<DeadLetteredMessageList>());
        services.TryAddSingleton<SagaHarnessRegistry>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton(typeof(ISagaObserver<>), typeof(HarnessSagaObserver<>)));
    }

    private static void RegisterTransportAndHarness(IServiceCollection services)
    {
        services.RemoveAll<InMemoryBrokerObserver>();
        services.RemoveAll<IInMemoryBrokerObserver>();
        services.AddSingleton(static sp =>
        {
            TestHarnessOptions harnessOptions = sp.GetRequiredService<TestHarnessOptions>();
            TimeProvider timeProvider = harnessOptions.TimeProvider
                ?? sp.GetService<TimeProvider>()
                ?? TimeProvider.System;

            return new InMemoryBrokerObserver(
                sp.GetRequiredService<ClientConfigurationSnapshot>(),
                sp.GetRequiredService<MessageTypeRegistry>(),
                sp.GetRequiredService<IMessageSerializer>(),
                timeProvider,
                sp.GetRequiredService<SentMessageList>(),
                sp.GetRequiredService<PublishedMessageList>(),
                sp.GetRequiredService<ScheduledMessageList>(),
                sp.GetRequiredService<ConsumedMessageList>(),
                sp.GetRequiredService<FaultedMessageList>(),
                sp.GetRequiredService<DeadLetteredMessageList>());
        });
        services.AddSingleton<IInMemoryBrokerObserver>(static sp => sp.GetRequiredService<InMemoryBrokerObserver>());

        services.RemoveAll<InMemoryBrokerState>();
        services.AddSingleton(static sp =>
        {
            TestHarnessOptions harnessOptions = sp.GetRequiredService<TestHarnessOptions>();
            TimeProvider timeProvider = harnessOptions.TimeProvider
                ?? sp.GetService<TimeProvider>()
                ?? TimeProvider.System;

            return new InMemoryBrokerState(
                harnessOptions,
                sp.GetRequiredService<ServiceBrokerClientOptions>(),
                sp.GetRequiredService<IMessageSerializer>(),
                timeProvider,
                sp.GetRequiredService<IInMemoryBrokerObserver>());
        });

        // Always replace any pre-existing IBrokerGrpcTransport descriptor (standalone or override).
        services.RemoveAll<IBrokerGrpcTransport>();
        services.AddSingleton<IBrokerGrpcTransport>(static sp =>
            new InMemoryBrokerGrpcTransport(sp.GetRequiredService<InMemoryBrokerState>()));

        services.RemoveAll<ServiceBrokerTestHarness>();
        services.RemoveAll<ITestHarness>();
        services.AddSingleton(static sp => new ServiceBrokerTestHarness(
            sp.GetRequiredService<IBus>(),
            sp.GetRequiredService<IRecurringMessageScheduler>(),
            sp.GetRequiredService<InMemoryBrokerState>(),
            sp.GetRequiredService<InMemoryBrokerObserver>(),
            sp.GetRequiredService<SentMessageList>(),
            sp.GetRequiredService<PublishedMessageList>(),
            sp.GetRequiredService<ScheduledMessageList>(),
            sp.GetRequiredService<ConsumedMessageList>(),
            sp.GetRequiredService<FaultedMessageList>(),
            sp.GetRequiredService<DeadLetteredMessageList>(),
            sp.GetRequiredService<SagaHarnessRegistry>(),
            sp,
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<TestHarnessOptions>(),
            sp.GetServices<IHostedService>(),
            sp.GetService<IEndpointStreamStateProvider>()));
        services.AddSingleton<ITestHarness>(static sp => sp.GetRequiredService<ServiceBrokerTestHarness>());
    }

    private static void EnsureObserverFilterForExistingClient(IServiceCollection services)
    {
        services.TryAddScoped<HarnessConsumeObserverFilter>();

        for (int i = 0; i < services.Count; i++)
        {
            ServiceDescriptor descriptor = services[i];
            if (descriptor.ServiceType != typeof(ClientConfigurationSnapshot))
            {
                continue;
            }

            if (descriptor.ImplementationInstance is ClientConfigurationSnapshot existing
                && !existing.GlobalConsumeFilterTypes.Contains(typeof(HarnessConsumeObserverFilter)))
            {
                ClientConfigurationSnapshot updated = existing with
                {
                    GlobalConsumeFilterTypes =
                    [
                        typeof(HarnessConsumeObserverFilter),
                        .. existing.GlobalConsumeFilterTypes,
                    ],
                };
                services[i] = ServiceDescriptor.Singleton(updated);
            }

            break;
        }
    }
}
