using ServiceBroker.Net.Client.Configuration;

namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Base class for convention-based saga definitions configuring receive endpoint naming,
/// concurrency limits, fault publishing, retries, and filters shared by all event adapters of a saga.
/// </summary>
/// <typeparam name="TState">The saga state type configured by this definition.</typeparam>
public abstract class SagaDefinition<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Gets or sets the optional explicit receive endpoint name overriding convention naming.
    /// </summary>
    public string? EndpointName { get; protected set; }

    /// <summary>
    /// Gets or sets the optional maximum concurrent message limit on the saga's receive endpoint.
    /// </summary>
    public int? ConcurrentMessageLimit { get; protected set; }

    /// <summary>
    /// Gets or sets the optional override controlling whether <c>Fault&lt;TMessage&gt;</c> events
    /// are published atomically on terminal dead-letter failures for the saga's receive endpoint.
    /// </summary>
    public bool? PublishFaults { get; protected set; }

    /// <summary>
    /// Applies this definition's settings and custom middleware configuration to <paramref name="endpointConfigurator"/>.
    /// </summary>
    /// <param name="endpointConfigurator">The receive endpoint configurator hosting the saga.</param>
    internal void ApplyTo(IReceiveEndpointConfigurator endpointConfigurator)
    {
        ArgumentNullException.ThrowIfNull(endpointConfigurator);

        if (ConcurrentMessageLimit is { } limit)
        {
            endpointConfigurator.ConcurrencyLimit = limit;
        }

        if (PublishFaults is { } publishFaults)
        {
            endpointConfigurator.PublishFaults = publishFaults;
        }

        ConfigureSaga(endpointConfigurator);
    }

    /// <summary>
    /// Override to configure endpoint-scoped retries, delayed redelivery, kill switch, circuit breaker,
    /// rate limiting, and consume filters for the saga endpoint.
    /// </summary>
    /// <param name="endpointConfigurator">The receive endpoint configurator to update.</param>
    protected virtual void ConfigureSaga(IReceiveEndpointConfigurator endpointConfigurator)
    {
    }
}
