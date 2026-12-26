using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Sagas.Configuration;

namespace ServiceBroker.Net.Sagas.Runtime;

/// <summary>
/// Concrete implementation of <see cref="ISagaRegistrationConfigurator{TState}"/> tracking whether
/// a saga repository provider was attached before startup validation completes.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
internal sealed class SagaRegistrationConfigurator<TState>(
    IServiceBrokerClientConfigurator clientConfigurator,
    IServiceCollection services,
    Type stateMachineType)
    : ISagaRegistrationConfigurator<TState>
    where TState : class, ISagaState
{
    public IServiceBrokerClientConfigurator ClientConfigurator { get; } =
        clientConfigurator ?? throw new ArgumentNullException(nameof(clientConfigurator));

    public IServiceCollection Services { get; } =
        services ?? throw new ArgumentNullException(nameof(services));

    public Type StateMachineType { get; } =
        stateMachineType ?? throw new ArgumentNullException(nameof(stateMachineType));

    public Type StateType => typeof(TState);

    public bool IsRepositoryConfigured { get; private set; }

    public void MarkRepositoryConfigured() => IsRepositoryConfigured = true;
}
