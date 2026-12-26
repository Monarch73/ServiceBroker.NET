using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Sagas.Configuration;
using ServiceBroker.Net.Sagas.Persistence;
using ServiceBroker.Net.Sagas.Runtime;

namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Registration extensions adding strongly typed saga state machines and in-memory persistence
/// to <see cref="IServiceBrokerClientConfigurator"/>.
/// </summary>
public static class ServiceBrokerSagaConfiguratorExtensions
{
    /// <summary>
    /// Registers a <see cref="ServiceBrokerStateMachine{TState}"/> and its closed-generic event consumer adapters.
    /// Call <c>.InMemoryRepository()</c> or <c>.EntityFrameworkRepository&lt;TState, TDbContext&gt;()</c> on the returned configurator.
    /// </summary>
    /// <typeparam name="TStateMachine">The concrete state machine type.</typeparam>
    /// <typeparam name="TState">The saga state type.</typeparam>
    /// <param name="clientConfigurator">The broker client configurator.</param>
    /// <returns>A fluent saga registration configurator used to attach a repository provider.</returns>
    public static ISagaRegistrationConfigurator<TState> AddSagaStateMachine<TStateMachine, TState>(
        this IServiceBrokerClientConfigurator clientConfigurator)
        where TStateMachine : ServiceBrokerStateMachine<TState>, new()
        where TState : class, ISagaState =>
        RegisterSagaStateMachine<TStateMachine, TState>(clientConfigurator, sagaDefinition: null);

    /// <summary>
    /// Registers a <see cref="ServiceBrokerStateMachine{TState}"/> with an explicit <see cref="SagaDefinition{TState}"/>
    /// configuring its shared receive endpoint, concurrency limit, fault publishing, and middleware pipeline.
    /// </summary>
    /// <typeparam name="TStateMachine">The concrete state machine type.</typeparam>
    /// <typeparam name="TState">The saga state type.</typeparam>
    /// <typeparam name="TDefinition">The concrete saga definition type.</typeparam>
    /// <param name="clientConfigurator">The broker client configurator.</param>
    /// <returns>A fluent saga registration configurator used to attach a repository provider.</returns>
    public static ISagaRegistrationConfigurator<TState> AddSagaStateMachine<TStateMachine, TState, TDefinition>(
        this IServiceBrokerClientConfigurator clientConfigurator)
        where TStateMachine : ServiceBrokerStateMachine<TState>, new()
        where TState : class, ISagaState
        where TDefinition : SagaDefinition<TState>, new() =>
        RegisterSagaStateMachine<TStateMachine, TState>(clientConfigurator, new TDefinition());

    /// <summary>
    /// Attaches a thread-safe <see cref="InMemorySagaRepository{TState}"/> with per-<c>CorrelationId</c> locking
    /// and JSON snapshot rollback to the saga registration.
    /// </summary>
    /// <typeparam name="TState">The saga state type.</typeparam>
    /// <param name="configurator">The saga registration configurator.</param>
    /// <param name="configure">Optional callback customizing <see cref="InMemorySagaRepositoryOptions"/>.</param>
    /// <returns>The updated <paramref name="configurator"/>.</returns>
    public static ISagaRegistrationConfigurator<TState> InMemoryRepository<TState>(
        this ISagaRegistrationConfigurator<TState> configurator,
        Action<InMemorySagaRepositoryOptions>? configure = null)
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(configurator);

        var options = new InMemorySagaRepositoryOptions();
        configure?.Invoke(options);

        IServiceCollection services = configurator.Services;
        services.TryAddSingleton(_ => new InMemorySagaStore<TState>(options));
        services.TryAddScoped<InMemorySagaRepository<TState>>();
        services.TryAddScoped<ISagaRepository<TState>>(static sp =>
            sp.GetRequiredService<InMemorySagaRepository<TState>>());
        services.TryAddScoped<ISagaQueryRepository<TState>>(static sp =>
            sp.GetRequiredService<InMemorySagaRepository<TState>>());

        configurator.MarkRepositoryConfigured();
        return configurator;
    }

    private static SagaRegistrationConfigurator<TState> RegisterSagaStateMachine<TStateMachine, TState>(
        IServiceBrokerClientConfigurator clientConfigurator,
        SagaDefinition<TState>? sagaDefinition)
        where TStateMachine : ServiceBrokerStateMachine<TState>, new()
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(clientConfigurator);

        if (clientConfigurator is not IServiceBrokerClientServiceConfigurator serviceConfigurator)
        {
            throw new ServiceBrokerConfigurationException(
                $"Client configurator '{clientConfigurator.GetType().FullName}' does not implement {nameof(IServiceBrokerClientServiceConfigurator)}.");
        }

        var stateMachine = new TStateMachine();
        SagaStateMachineGraph<TState> graph = stateMachine.CompiledGraph;
        string defaultEndpointName = string.IsNullOrWhiteSpace(sagaDefinition?.EndpointName)
            ? SagaEndpointNameFormatter.FormatEndpointName(typeof(TStateMachine))
            : sagaDefinition.EndpointName;

        IServiceCollection services = serviceConfigurator.Services;
        services.TryAddSingleton(stateMachine);
        services.TryAddSingleton<ServiceBrokerStateMachine<TState>>(stateMachine);
        services.TryAddSingleton(graph);
        services.TryAddSingleton(sp => new SagaMessageDispatcher<TStateMachine, TState>(
            graph,
            sp.GetService<ILogger<SagaMessageDispatcher<TStateMachine, TState>>>(),
            defaultEndpointName));

        var appliedEndpoints = new ConditionalWeakTable<IReceiveEndpointConfigurator, object>();
        foreach (Type messageType in graph.EventsByMessageType.Keys)
        {
            Type consumerType = typeof(SagaEventConsumer<,,>).MakeGenericType(
                typeof(TStateMachine),
                typeof(TState),
                messageType);

            var consumerDefinition = new SagaEventConsumerDefinition<TState>(
                consumerType,
                defaultEndpointName,
                sagaDefinition,
                appliedEndpoints);

            serviceConfigurator.AddConsumer(consumerType, consumerDefinition);
        }

        var registration = new SagaRegistrationConfigurator<TState>(
            clientConfigurator,
            services,
            typeof(TStateMachine));

        serviceConfigurator.ConfigurePostRegistration(registeredServices =>
        {
            if (!registration.IsRepositoryConfigured
                && !registeredServices.Any(static d => d.ServiceType == typeof(ISagaRepository<TState>)))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Saga state machine '{typeof(TStateMachine).Name}' (state '{typeof(TState).Name}') has no repository configured. " +
                    $"Call .InMemoryRepository() or .EntityFrameworkRepository<{typeof(TState).Name}, TDbContext>() on the configurator returned by AddSagaStateMachine.");
            }
        });

        return registration;
    }
}
