using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore;

/// <summary>
/// Fluent DI registration extensions enabling EF Core transactional outbox and global consumer inbox
/// middleware on <see cref="IServiceBrokerClientConfigurator"/>.
/// </summary>
public static class EntityFrameworkOutboxConfiguratorExtensions
{
    /// <summary>
    /// Registers the EF Core transactional outbox, consumer inbox, stores, and background delivery/cleanup services
    /// bound to <typeparamref name="TDbContext"/>.
    /// </summary>
    /// <typeparam name="TDbContext">The application <see cref="DbContext"/> type mapped with outbox/inbox entities.</typeparam>
    /// <param name="configurator">The ServiceBroker.NET client configurator.</param>
    /// <param name="configure">Optional callback to customize outbox/inbox options.</param>
    /// <returns>The same <paramref name="configurator"/> for fluent chaining.</returns>
    public static IServiceBrokerClientConfigurator AddEntityFrameworkOutbox<TDbContext>(
        this IServiceBrokerClientConfigurator configurator,
        Action<IEntityFrameworkOutboxConfigurator>? configure = null)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(configurator);

        if (configurator is not IServiceBrokerClientServiceConfigurator serviceConfigurator)
        {
            throw new ServiceBrokerConfigurationException(
                $"The configurator of type '{configurator.GetType().FullName}' does not implement '{nameof(IServiceBrokerClientServiceConfigurator)}'.");
        }

        var outboxConfigurator = new EntityFrameworkOutboxConfigurator();
        configure?.Invoke(outboxConfigurator);
        EfCoreOutboxOptions options = outboxConfigurator.BuildOptions();

        Type? customStrategyType = options.LockStrategyKind == OutboxLockStrategyKind.Custom
            ? ValidateCustomLockStrategyType(options.CustomLockStrategyType)
            : null;

        IServiceCollection services = serviceConfigurator.Services;
        if (services.Any(static d => d.ServiceType == typeof(EfCoreOutboxOptions<TDbContext>)))
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(AddEntityFrameworkOutbox)}<{typeof(TDbContext).Name}>() has already been registered on this service collection.");
        }

        if (options.UseBusOutbox)
        {
            ValidateAndRegisterBusOutboxMarker<TDbContext>(services);
        }

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(new EfCoreOutboxOptions<TDbContext>(options));

        if (customStrategyType is not null)
        {
            services.TryAddSingleton(customStrategyType);
        }

        services.AddSingleton(sp => CreateLockStrategyRegistration<TDbContext>(sp, options, customStrategyType));
        services.AddSingleton<OutboxDeliverySignal<TDbContext>>();

        services.AddScoped<EfCoreOutboxMessageBuffer<TDbContext>>();
        services.TryAddScoped<IOutboxMessageBuffer>(static sp => sp.GetRequiredService<EfCoreOutboxMessageBuffer<TDbContext>>());

        services.AddScoped<EfCoreOutboxStore<TDbContext>>(static sp => new EfCoreOutboxStore<TDbContext>(
            sp.GetRequiredService<TDbContext>(),
            sp.GetRequiredService<OutboxLockStrategyRegistration<TDbContext>>().Strategy));
        services.TryAddScoped<IOutboxStore>(static sp => sp.GetRequiredService<EfCoreOutboxStore<TDbContext>>());

        services.AddScoped<EfCoreInboxStore<TDbContext>>();
        services.TryAddScoped<IInboxStore>(static sp => sp.GetRequiredService<EfCoreInboxStore<TDbContext>>());

        services.AddScoped<InboxConsumeFilter<TDbContext>>();

        services.AddSingleton<OutboxDeliveryService<TDbContext>>();
        services.TryAddSingleton<IOutboxDeliveryService>(static sp => sp.GetRequiredService<OutboxDeliveryService<TDbContext>>());
        if (!options.DisableDeliveryService)
        {
            services.AddSingleton<IHostedService>(static sp => sp.GetRequiredService<OutboxDeliveryService<TDbContext>>());
        }

        services.AddSingleton<InboxCleanupService<TDbContext>>();
        if (!options.DisableInboxCleanupService)
        {
            services.AddSingleton<IHostedService>(static sp => sp.GetRequiredService<InboxCleanupService<TDbContext>>());
        }

        if (options.UseBusOutbox)
        {
            serviceConfigurator.ConfigurePostRegistration(static postServices =>
            {
                postServices.RemoveAll<IPublishEndpoint>();
                postServices.RemoveAll<ISendEndpointProvider>();
                postServices.RemoveAll<IMessageScheduler>();
                postServices.AddScoped<IPublishEndpoint, OutboxPublishEndpoint<TDbContext>>();
                postServices.AddScoped<ISendEndpointProvider, OutboxSendEndpointProvider<TDbContext>>();
                postServices.AddScoped<IMessageScheduler>(static sp => new OutboxMessageScheduler<TDbContext>(
                    sp,
                    sp.GetRequiredService<IBrokerConsumeOutgoingScope>(),
                    sp.GetRequiredService<IBrokerEnvelopePreparer>(),
                    sp.GetRequiredService<EfCoreOutboxMessageBuffer<TDbContext>>(),
                    sp.GetRequiredService<EfCoreOutboxStore<TDbContext>>(),
                    sp.GetRequiredService<IBus>(),
                    sp.GetRequiredService<TimeProvider>()));
            });
        }

        return configurator;
    }

    /// <summary>
    /// Registers <see cref="InboxConsumeFilter{TDbContext}"/> as a global consume filter across all receive endpoints.
    /// </summary>
    /// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
    /// <param name="configurator">The ServiceBroker.NET client configurator.</param>
    /// <returns>The same <paramref name="configurator"/> for fluent chaining.</returns>
    public static IServiceBrokerClientConfigurator UseEntityFrameworkInbox<TDbContext>(
        this IServiceBrokerClientConfigurator configurator)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(configurator);
        return configurator.AddConsumeFilter<InboxConsumeFilter<TDbContext>>();
    }

    private static Type ValidateCustomLockStrategyType(Type? strategyType)
    {
        if (strategyType is null
            || !typeof(IOutboxLockStrategy).IsAssignableFrom(strategyType)
            || strategyType.IsAbstract
            || strategyType.IsInterface)
        {
            throw new ServiceBrokerConfigurationException(
                $"Custom outbox lock strategy type '{strategyType?.FullName ?? "(null)"}' must be a non-abstract class implementing '{nameof(IOutboxLockStrategy)}'.");
        }

        return strategyType;
    }

    private static void ValidateAndRegisterBusOutboxMarker<TDbContext>(IServiceCollection services)
        where TDbContext : DbContext
    {
        ServiceDescriptor? existingDescriptor = services.FirstOrDefault(
            static d => d.ServiceType == typeof(BusOutboxRegistrationMarker));

        if (existingDescriptor?.ImplementationInstance is BusOutboxRegistrationMarker existing
            && existing.DbContextType != typeof(TDbContext))
        {
            throw new ServiceBrokerConfigurationException(
                $"UseBusOutbox() is already registered for DbContext '{existing.DbContextType.Name}' and cannot also be registered for '{typeof(TDbContext).Name}'.");
        }

        if (existingDescriptor is null)
        {
            services.AddSingleton(new BusOutboxRegistrationMarker(typeof(TDbContext)));
        }
    }

    private static OutboxLockStrategyRegistration<TDbContext> CreateLockStrategyRegistration<TDbContext>(
        IServiceProvider serviceProvider,
        EfCoreOutboxOptions options,
        Type? customStrategyType)
        where TDbContext : DbContext
    {
        IOutboxLockStrategy strategy = options.LockStrategyKind switch
        {
            OutboxLockStrategyKind.SqlServer => new SqlServerOutboxLockStrategy(),
            OutboxLockStrategyKind.Postgres => new PostgresOutboxLockStrategy(),
            OutboxLockStrategyKind.Generic => new GenericOutboxLockStrategy(),
            OutboxLockStrategyKind.Custom when customStrategyType is not null =>
                (IOutboxLockStrategy)serviceProvider.GetRequiredService(customStrategyType),
            _ => new AutoDetectOutboxLockStrategy(),
        };

        return new OutboxLockStrategyRegistration<TDbContext>(strategy);
    }
}
