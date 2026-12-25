namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Base class for convention-based consumer definitions that configure endpoint naming, concurrency,
/// resilience policies, and endpoint-scoped consume filters for <typeparamref name="TConsumer"/>.
/// </summary>
/// <typeparam name="TConsumer">The consumer class configured by this definition.</typeparam>
public abstract class ConsumerDefinition<TConsumer> : IConsumerDefinition
    where TConsumer : class
{
    /// <inheritdoc />
    public Type ConsumerType => typeof(TConsumer);

    /// <inheritdoc />
    public string? EndpointName { get; protected set; }

    /// <inheritdoc />
    public int? ConcurrentMessageLimit { get; protected set; }

    /// <inheritdoc />
    public bool? PublishFaults { get; protected set; }

    /// <inheritdoc />
    void IConsumerDefinition.Configure(IReceiveEndpointConfigurator endpointConfigurator)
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

        ConfigureConsumer(endpointConfigurator);
    }

    /// <summary>
    /// Override to configure endpoint-scoped retries, delayed redelivery, kill switch, circuit breaker,
    /// rate limiting, and consume filters for <typeparamref name="TConsumer"/>.
    /// </summary>
    /// <param name="endpointConfigurator">The receive endpoint configurator to update.</param>
    protected virtual void ConfigureConsumer(IReceiveEndpointConfigurator endpointConfigurator)
    {
    }
}
