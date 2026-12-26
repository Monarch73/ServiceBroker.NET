using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Sagas.Configuration;
using ServiceBroker.Net.Sagas.Runtime;

namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Receive-endpoint binding extensions for explicitly hosting saga state machines on a named endpoint.
/// </summary>
public static class ServiceBrokerSagaEndpointExtensions
{
    /// <summary>
    /// Binds all event consumer adapters for <typeparamref name="TStateMachine"/> onto <paramref name="endpoint"/>.
    /// When combined with <c>ConfigureEndpoints()</c>, the explicitly bound saga adapters do not generate a duplicate convention endpoint.
    /// </summary>
    /// <typeparam name="TStateMachine">The concrete state machine type.</typeparam>
    /// <typeparam name="TState">The saga state type.</typeparam>
    /// <param name="endpoint">The target receive endpoint configurator.</param>
    /// <returns>The updated <paramref name="endpoint"/>.</returns>
    public static IReceiveEndpointConfigurator ConfigureSaga<TStateMachine, TState>(
        this IReceiveEndpointConfigurator endpoint)
        where TStateMachine : ServiceBrokerStateMachine<TState>, new()
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        var stateMachine = new TStateMachine();
        SagaStateMachineGraph<TState> graph = stateMachine.CompiledGraph;

        foreach (Type messageType in graph.EventsByMessageType.Keys)
        {
            Type consumerType = typeof(SagaEventConsumer<,,>).MakeGenericType(
                typeof(TStateMachine),
                typeof(TState),
                messageType);

            endpoint.ConfigureConsumer(consumerType);
        }

        return endpoint;
    }
}
