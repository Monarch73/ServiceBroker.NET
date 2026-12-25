using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Non-generic contract for convention-based consumer and receive endpoint definitions discovered during registration.
/// </summary>
public interface IConsumerDefinition
{
    /// <summary>
    /// Gets the consumer type configured by this definition.
    /// </summary>
    Type ConsumerType { get; }

    /// <summary>
    /// Gets the optional explicit receive endpoint name overriding <see cref="IEndpointNameFormatter"/>.
    /// </summary>
    string? EndpointName { get; }

    /// <summary>
    /// Gets the optional concurrent message limit applied to the receive endpoint.
    /// </summary>
    int? ConcurrentMessageLimit { get; }

    /// <summary>
    /// Gets the optional override controlling whether <c>Fault&lt;TMessage&gt;</c> events are published
    /// atomically on terminal dead-letter failures for the receive endpoint hosting this consumer.
    /// </summary>
    bool? PublishFaults { get; }

    /// <summary>
    /// Applies this definition's settings and middleware configuration to <paramref name="endpointConfigurator"/>.
    /// </summary>
    /// <param name="endpointConfigurator">The receive endpoint configurator to update.</param>
    void Configure(IReceiveEndpointConfigurator endpointConfigurator);
}
