using System.Reflection;
using System.Text.Json;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Fluent root configurator for <c>services.AddServiceBrokerClient(...)</c> (<c>SPEC-06</c> Section 3.2).
/// </summary>
public interface IServiceBrokerClientConfigurator
{
    /// <summary>Configures connection and runtime options for <c>ServiceBroker.Net.Service</c>.</summary>
    IServiceBrokerClientConfigurator UseBrokerService(Action<ServiceBrokerClientOptions> configure);

    /// <summary>Customizes default <see cref="JsonSerializerOptions"/> used by <see cref="SystemTextJsonMessageSerializer"/>.</summary>
    IServiceBrokerClientConfigurator ConfigureJsonOptions(Action<JsonSerializerOptions> configure);

    /// <summary>Replaces the default <see cref="IMessageSerializer"/> implementation.</summary>
    IServiceBrokerClientConfigurator UseMessageSerializer<TSerializer>() where TSerializer : class, IMessageSerializer;

    /// <summary>Replaces the default <see cref="IEndpointNameFormatter"/> used by <see cref="ConfigureEndpoints"/>.</summary>
    IServiceBrokerClientConfigurator UseEndpointNameFormatter<TFormatter>() where TFormatter : class, IEndpointNameFormatter;

    /// <summary>Replaces the default <see cref="IMessageTypeNameFormatter"/>.</summary>
    IServiceBrokerClientConfigurator UseMessageTypeNameFormatter<TFormatter>() where TFormatter : class, IMessageTypeNameFormatter;

    /// <summary>
    /// Registers a DI-managed <see cref="IClientCredentialsProvider"/> implementation as a singleton
    /// to attach per-call authentication metadata to outgoing gRPC calls.
    /// </summary>
    /// <typeparam name="TProvider">The credentials provider implementation type.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator UseCredentialsProvider<TProvider>()
        where TProvider : class, IClientCredentialsProvider;

    /// <summary>Registers a schema upcaster executed prior to payload deserialization (<c>FR-005</c>).</summary>
    IServiceBrokerClientConfigurator AddMessageUpcaster<TUpcaster>() where TUpcaster : class, IMessageUpcaster;

    /// <summary>Pre-registers a concrete message contract type in <see cref="MessageTypeRegistry"/> (enabling interface-based polymorphic deserialization, <c>FR-028</c>).</summary>
    IServiceBrokerClientConfigurator AddMessageType<TMessage>() where TMessage : class;

    /// <summary>Adds a global consume middleware filter executed in FIFO registration order (<c>FR-019</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;

    /// <summary>Adds a global point-to-point send middleware filter executed in FIFO registration order (<c>FR-019</c>).</summary>
    IServiceBrokerClientConfigurator AddSendFilter<TFilter>() where TFilter : class, ISendFilter;

    /// <summary>Adds a global publish middleware filter executed in FIFO registration order (<c>FR-019</c>).</summary>
    IServiceBrokerClientConfigurator AddPublishFilter<TFilter>() where TFilter : class, IPublishFilter;

    /// <summary>Explicitly registers a consumer class implementing one or more <see cref="IConsumer{TMessage}"/> interfaces (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumer<TConsumer>() where TConsumer : class;

    /// <summary>Scans the specified assemblies and registers all concrete non-abstract <see cref="IConsumer{TMessage}"/> types (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumers(params ReadOnlySpan<Assembly> assemblies);

    /// <summary>Explicitly configures a named receive endpoint and its bound consumers (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator ReceiveEndpoint(string endpointName, Action<IReceiveEndpointConfigurator> configure);

    /// <summary>Automatically binds any registered consumers not yet assigned to an explicit endpoint using <see cref="IEndpointNameFormatter"/> (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator ConfigureEndpoints();

    /// <summary>Configures the default Tier 1 immediate in-process retry policy applied to all receive endpoints (<c>FR-036</c>).</summary>
    IServiceBrokerClientConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);

    /// <summary>Configures the default Tier 2 durable delayed redelivery policy applied to all receive endpoints (<c>FR-037</c>).</summary>
    IServiceBrokerClientConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);

    /// <summary>Registers default destination endpoint routing and timeout for strongly typed <see cref="IRequestClient{TRequest}"/> resolution (<c>SPEC-06</c> §3.2).</summary>
    /// <typeparam name="TRequest">The request message contract type.</typeparam>
    /// <param name="destinationEndpoint">Optional explicit destination receive endpoint name.</param>
    /// <param name="timeout">Optional default request timeout.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null) where TRequest : class;
}
