using Microsoft.Extensions.DependencyInjection;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Additive configurator interface exposing the underlying <see cref="IServiceCollection"/> and
/// post-registration hooks for ServiceBroker.NET extension packages without breaking
/// <see cref="IServiceBrokerClientConfigurator"/> binary compatibility.
/// </summary>
public interface IServiceBrokerClientServiceConfigurator
{
    /// <summary>
    /// Gets the target <see cref="IServiceCollection"/> being configured.
    /// </summary>
    IServiceCollection Services { get; }

    /// <summary>
    /// Registers a callback invoked in FIFO order after core <c>ServiceBroker.Net.Client</c>
    /// registrations (including scoped <c>ISendEndpointProvider</c>, <c>IPublishEndpoint</c>,
    /// and hosted services) have been added.
    /// </summary>
    /// <param name="configure">The post-registration configuration callback.</param>
    void ConfigurePostRegistration(Action<IServiceCollection> configure);

    /// <summary>
    /// Registers a concrete consumer type implementing one or more <c>IConsumer&lt;TMessage&gt;</c> interfaces
    /// together with an optional explicit <see cref="IConsumerDefinition"/>.
    /// </summary>
    /// <param name="consumerType">The concrete, non-abstract, non-open-generic consumer type.</param>
    /// <param name="definition">Optional explicit consumer definition overriding any scanned definition.</param>
    void AddConsumer(Type consumerType, IConsumerDefinition? definition = null);
}
