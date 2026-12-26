using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Configuration;
using ServiceBroker.Net.Sagas.Persistence;

namespace ServiceBroker.Net.EntityFrameworkCore;

/// <summary>
/// Registration extensions attaching <see cref="EntityFrameworkSagaRepository{TState, TDbContext}"/>
/// to a saga state machine registration.
/// </summary>
public static class EntityFrameworkSagaConfiguratorExtensions
{
    /// <summary>
    /// Attaches an EF Core saga repository backed by <typeparamref name="TDbContext"/> supporting
    /// optimistic concurrency retries, pessimistic row locking, and atomic outbox/inbox commits.
    /// </summary>
    /// <typeparam name="TState">The saga state type.</typeparam>
    /// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
    /// <param name="configurator">The saga registration configurator.</param>
    /// <param name="configure">Optional callback customizing concurrency mode, locking strategy, isolation level, and retry policy.</param>
    /// <returns>The updated <paramref name="configurator"/>.</returns>
    public static ISagaRegistrationConfigurator<TState> EntityFrameworkRepository<TState, TDbContext>(
        this ISagaRegistrationConfigurator<TState> configurator,
        Action<IEfCoreSagaRepositoryConfigurator>? configure = null)
        where TState : class, ISagaState
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(configurator);

        var repoConfigurator = new EfCoreSagaRepositoryConfigurator();
        configure?.Invoke(repoConfigurator);
        EfCoreSagaRepositoryOptions options = repoConfigurator.BuildOptions();

        Type? customStrategyType = options.LockStrategyKind == SagaLockStrategyKind.Custom
            ? options.CustomLockStrategyType
            : null;

        IServiceCollection services = configurator.Services;
        services.TryAddSingleton(TimeProvider.System);

        if (customStrategyType is not null)
        {
            services.TryAddSingleton(customStrategyType);
        }

        services.TryAddSingleton(sp => CreateLockStrategyRegistration<TState, TDbContext>(sp, options, customStrategyType));
        services.TryAddScoped(static sp => new EntityFrameworkSagaRepository<TState, TDbContext>(
            sp.GetRequiredService<TDbContext>(),
            sp.GetRequiredService<SagaLockStrategyRegistration<TState, TDbContext>>(),
            sp,
            sp.GetService<TimeProvider>(),
            sp.GetService<IBrokerConsumeOutgoingScope>()));
        services.TryAddScoped<ISagaRepository<TState>>(static sp =>
            sp.GetRequiredService<EntityFrameworkSagaRepository<TState, TDbContext>>());
        services.TryAddScoped<ISagaQueryRepository<TState>>(static sp =>
            sp.GetRequiredService<EntityFrameworkSagaRepository<TState, TDbContext>>());

        configurator.MarkRepositoryConfigured();
        return configurator;
    }

    private static SagaLockStrategyRegistration<TState, TDbContext> CreateLockStrategyRegistration<TState, TDbContext>(
        IServiceProvider serviceProvider,
        EfCoreSagaRepositoryOptions options,
        Type? customStrategyType)
        where TState : class, ISagaState
        where TDbContext : DbContext
    {
        ISagaLockStrategy strategy = options.LockStrategyKind switch
        {
            SagaLockStrategyKind.SqlServer => new SqlServerSagaLockStrategy(),
            SagaLockStrategyKind.Postgres => new PostgresSagaLockStrategy(),
            SagaLockStrategyKind.Generic => new GenericSagaLockStrategy(),
            SagaLockStrategyKind.Custom when customStrategyType is not null =>
                (ISagaLockStrategy)serviceProvider.GetRequiredService(customStrategyType),
            _ => new AutoDetectSagaLockStrategy(),
        };

        return new SagaLockStrategyRegistration<TState, TDbContext>(strategy, options);
    }
}
