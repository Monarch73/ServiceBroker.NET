using System.Runtime.CompilerServices;
using ServiceBroker.Net.Client.Configuration;

namespace ServiceBroker.Net.Sagas.Runtime;

/// <summary>
/// Consumer definition assigning all event consumer adapters of a saga to a single shared receive endpoint
/// and invoking <see cref="SagaDefinition{TState}.ApplyTo"/> at most once per endpoint configurator.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
internal sealed class SagaEventConsumerDefinition<TState>(
    Type consumerType,
    string endpointName,
    SagaDefinition<TState>? sagaDefinition,
    ConditionalWeakTable<IReceiveEndpointConfigurator, object> appliedEndpoints)
    : IConsumerDefinition
    where TState : class, ISagaState
{
    private static readonly object AppliedMarker = new();

    private readonly SagaDefinition<TState>? _sagaDefinition = sagaDefinition;
    private readonly ConditionalWeakTable<IReceiveEndpointConfigurator, object> _appliedEndpoints =
        appliedEndpoints ?? throw new ArgumentNullException(nameof(appliedEndpoints));

    public Type ConsumerType { get; } = consumerType ?? throw new ArgumentNullException(nameof(consumerType));

    public string? EndpointName { get; } = endpointName;

    public int? ConcurrentMessageLimit => _sagaDefinition?.ConcurrentMessageLimit;

    public bool? PublishFaults => _sagaDefinition?.PublishFaults;

    public void Configure(IReceiveEndpointConfigurator endpointConfigurator)
    {
        ArgumentNullException.ThrowIfNull(endpointConfigurator);

        if (_sagaDefinition is null)
        {
            return;
        }

        // Ensure SagaDefinition.ConfigureSaga runs strictly once per shared endpoint configurator
        // even when multiple event consumer adapters share the same saga endpoint.
        if (_appliedEndpoints.TryAdd(endpointConfigurator, AppliedMarker))
        {
            _sagaDefinition.ApplyTo(endpointConfigurator);
        }
    }
}
