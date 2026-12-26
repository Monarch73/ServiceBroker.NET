using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;

namespace ServiceBroker.Net.Sagas.Configuration;

/// <summary>
/// Fluent registration configurator returned by <c>AddSagaStateMachine</c> allowing callers
/// to attach a durable or in-memory saga repository provider.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public interface ISagaRegistrationConfigurator<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Gets the underlying broker client configurator.
    /// </summary>
    IServiceBrokerClientConfigurator ClientConfigurator { get; }

    /// <summary>
    /// Gets the target <see cref="IServiceCollection"/> receiving saga registrations.
    /// </summary>
    IServiceCollection Services { get; }

    /// <summary>
    /// Gets the registered concrete <see cref="ServiceBrokerStateMachine{TState}"/> subtype.
    /// </summary>
    Type StateMachineType { get; }

    /// <summary>
    /// Gets the saga state CLR type (<typeparamref name="TState"/>).
    /// </summary>
    Type StateType { get; }

    /// <summary>
    /// Marks that a repository provider (<c>ISagaRepository&lt;TState&gt;</c>) has been configured
    /// for this saga registration so startup validation succeeds.
    /// </summary>
    void MarkRepositoryConfigured();
}
